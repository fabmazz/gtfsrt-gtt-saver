from collections import namedtuple
from .logger import MyLogger
from threading import Lock
from pathlib import Path

from datetime import datetime
import time

import urllib.error
import http.client

from . import io_lib
from . import matolib
from . import gtt_updates
from warnings import warn

from concurrent.futures import ThreadPoolExecutor, wait

get_time_now = lambda: datetime.now()

def logdebug(logger,message):
    if logger is not None:
        logger.debug(message)
    else:
        print(message)

class Update:
    """
    Basic class to hold the updates data
    """
    def __init__(self, up_data, logger):
        news = up_data["vehicle"]
        tripdat = news["trip"]
        self.timest = news["timestamp"]
        self.veh_num = news["vehicle"]["label"]
        self.route =  tripdat["route_id"]
        self.trip_id = tripdat["trip_id"]
        #self.start_date 

        self.data = {
            "timestamp": self.timest,
            "veh": self.veh_num
        }
        self.logger = logger
        for k in tripdat:
            self.data[k] = tripdat[k]
        for k in news["position"]:
            self.data[k] = news["position"][k]


    def __hash__(self):
        return hash((self.timest, self.veh_num, self.route, self.trip_id))
    
    def __eq__(self, other):
        return self.timest == other.timest and self.veh_num == other.veh_num and self.route == other.route

    def __str__(self):
        return f"ts: {self.timest}, veh: {self.veh_num}, route: {self.route}"

    def get_service_day(self):
        try:
            return self.data["start_date"]
        except:
            self.logger.debug("Update has no start_date")
            return "00000000"

Result = namedtuple("Result", ["data","error"])

def get_parse_updates(logger=None,session=None, ntries=40):
    gotit = False
    count=0
    while (not gotit and count<ntries):
        try:
            data = gtt_updates.get_updates(session=session)
            gotit = True
        except urllib.error.HTTPError as e:
            logdebug(logger,"Got "+e.msg+" , Retrying")
        except http.client.RemoteDisconnected as e:
            logdebug(logger,"Remote disconnected, Retrying")
        except Exception as ex:
            logdebug(logger,f"Generic error: {ex}, retrying")
        finally:
            count+=1

    if not gotit:
        warn(f"Cannot get an update after {ntries} trials")
        logdebug(logger,f"Cannot get an update after {ntries} trials")
        return Result(tuple(),"TRIALOUT")

    keys = data.keys()
    if len(keys)>2 or "header" not in keys or "entity" not in keys:
        logdebug(keys)
    
    if "entity" not in keys:
        logdebug("NO PAYLOAD")
        return Result(tuple(), "EMPTY")

    return Result((Update(d) for d in data["entity"]), None)

def last_pattern_timestamp(patts):
    t=-3
    for p in patts:
        if p["timestamp"] > t:
            t = p["timestamp"]
    return t

class DataSaver:
    def __init__(self, outfolder, logger):

        self.executor = ThreadPoolExecutor(3)
        self.logger = logger

        self.patterns_lock = Lock()
        self.trips_lock = Lock()

        self.patterns_future = []
        self.trips_future = []

        self.reset()

        ##file names
        self.outfold = Path(outfolder)
        timenow =  get_time_now()
        self.patterns_fname = io_lib.get_pattern_fname_path(self.outfold, timenow)
        self.trips_fname = io_lib.get_trips_fname_path(self.outfold, timenow)

        if(self.patterns_fname.exists()):
            self.patterns_down = io_lib.read_json_zstd(self.patterns_fname)
        else:
            self.logger.info("No patterns file")
            self.patterns_down = {}

        #init trips
        if(self.trips_fname.exists()):
            self.trips_down = io_lib.read_json_zstd(self.trips_fname)
            self.downloaded_tripIds = set(t["gtfsId"] for t in self.trips_down)
            self.logger.info(f"Loaded {len(self.downloaded_tripIds)} trips")

        else:
            self.logger.info("No trips file")
            self.trips_down = []
            self.downloaded_tripIds = set()


    def reset(self):
        pass

        

    def download_patternInfo(self,patterncode):
        patterns_down = self.patterns_down
        try:
            pattern = matolib.get_pattern_info(patterncode)
            pattern["timestamp"] = int(time.time())
            code = pattern["code"]
            with self.patterns_lock: 
                ## use lock
                if code not in patterns_down:
                    patterns_down[code] = [pattern]
                else:
                    found = False
                    #h1 = hash(pattern["stops"])
                    for p in patterns_down[code]:
                        if p["patternGeometry"]["points"] == pattern["patternGeometry"]["points"]:
                            found = True
                            p["timestamp"] = pattern["timestamp"]
                            break
                    if not found:
                        print(f"Current pattern {code} not found, appending")
                        patterns_down[code].append(pattern)

                #PATTERNS_DOWN[code] = pattern
            
        except Exception as e:
            logdebug(self.logger,f"Cannot download pattern {patterncode}, ex: {e}")

    def download_tripinfo(self,gtfsname, lineid):
        #global DOWNLOADED_TRIPS, TRIPS_DOWN, PATTERNS_DOWN
        
        downloadedTrips = self.downloaded_tripIds
        tripsDown = self.trips_down
        patternsDown = self.patterns_down
        
        gtfsid=f"gtt:{gtfsname}"
        if gtfsid=="gtt:NoneU":
            # in some cases the trip is a text 'None'
            return
        if gtfsid in downloadedTrips:
            ## already downloaded
            return
        try:
            trip_d = matolib.get_trip_info(gtfsid)
            md = datetime.now()
            tripelm = dict(gtfsId=trip_d["gtfsId"], serviceId=trip_d["serviceId"], headsign=trip_d["tripHeadsign"],
                                routeId=trip_d["route"]["gtfsId"], patternCode=trip_d["pattern"]["code"],
                                patternDate=io_lib.format_date_pattern(md))
            #print(f"Download trip {gtfsid} info, route {lineid}")
            with self.trips_lock():
                tripsDown.append(tripelm)
                downloadedTrips.add(gtfsid)

            patCode = tripelm["patternCode"]
            ts = int(time.time())
            with self.patterns_lock():
                if(patCode not in patternsDown) or (
                    last_pattern_timestamp(patternsDown[patCode])-ts > (2)*3600): ## 8 hours have already passed
                    self.patterns_future.append(
                        self.executor.submit(self.download_patternInfo, patCode)
                    )

        except Exception as e:
            ### nothing work
            #print(f"Download info for trip {gtfsid},  gtfsid: {gtfsid}"")
            logdebug(f"Failed to download data for trip {gtfsid}, route {lineid} error: {e}")