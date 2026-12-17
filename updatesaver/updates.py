"""
Copyright (C) 2025 Fabio Mazza

This file is part of GTFS-GTT-UpdateSaver.

GTFS-GTT-UpdateSaver is free software: you can redistribute it and/or modify
it under the terms of the GNU Lesser General Public License as published by
the Free Software Foundation, either version 3 of the License, or
(at your option) any later version.

GTFS-GTT-UpdateSaver is distributed in the hope that it will be useful,
but WITHOUT ANY WARRANTY; without even the implied warranty of
MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the 
GNU Lesser General Public License for more details.

You should have received a copy of the GNU Lesser General Public License
along with GTFS-GTT-UpdateSaver.  If not, see <http://www.gnu.org/licenses/>.
"""

from collections import namedtuple
from threading import Lock
from pathlib import Path

import datetime
import time

from typing import Iterable, final
import urllib.error
import http.client
import requests
from typing_extensions import override

from updatesaver.datasaver import DataCollector

from . import io_lib
from . import matolib
from . import gtt_updates
from . import iomsg
from .logging import ActiveTracker, RemoteMonitor, run_script_f
from warnings import warn
from logging import Logger

from concurrent.futures import ThreadPoolExecutor, wait

get_time_now = lambda: datetime.datetime.now()

def logdebug(logger,message):
    if logger is not None:
        logger.debug(message)
    else:
        print(message)

def get_cut_date(HOUR_CUT,next_day=False):
    now = datetime.datetime.now()
    if next_day:
        now += datetime.timedelta(days=1.)
    defin = datetime.datetime(now.year, now.month, now.day , *HOUR_CUT)
    return defin

class Update:
    """
    Basic class to hold the updates data
    """
    def __init__(self, up_data):
        dat = up_data.vehicle
        tripdat = dat.trip
        self.timest: int = dat.timestamp
        self.veh_num: str = dat.vehicle.label
        self.route: str =  tripdat.route_id
        ### new thing: trip_id is sometimes not given
        self.trip_id: str = tripdat.trip_id if tripdat.HasField("trip_id") else ""
        #self.start_date 

        self.data = {
            "timestamp": self.timest,
            "veh": self.veh_num
        }
        #self.logger = logger
        for k in ["start_time","start_date", "schedule_relationship", "route_id"]:
            self.data[k] = getattr(tripdat, k) if tripdat.HasField(k) else ""
        pos = dat.position
        for el in pos.ListFields():
            k = str(el[0].name)
            self.data[k] = el[1]

    def to_dict(self):
        out = dict(self.data)
        out["veh"] = self.veh_num
        out["route_id"] = self.route
        out["timestamp"] = self.timest
        out["trip_id"] = self.trip_id
        return out

    def get_data(self, key:str):
        if key in self.data:
            return self.data[key]
        else:
            return None

    def get_position(self):
        return (self.get_data("latitude"), self.get_data("longitude"))

    @override
    def __repr__(self) -> str:
        return f"Update(veh={self.veh_num},route={self.route},trip_id={self.trip_id},tstamp={self.data['timestamp']},lat={self.data['latitude']},lon={self.data['longitude']})"

    @override
    def __hash__(self):
        return hash((self.timest, self.veh_num, self.route, self.trip_id))
    
    @override
    def __eq__(self, other):
        return isinstance(other, Update) and self.timest == other.timest and self.veh_num == other.veh_num \
            and self.route == other.route and self.trip_id == other.trip_id

    @override
    def __str__(self):
        return f"ts: {self.timest}, veh: {self.veh_num}, route: {self.route}"

    def get_service_day(self):
        s = self.get_data("start_date")
        default = "00000000"
        try:
            if s is None or len(s)==0:
                return default
            else:
                return str(s)
        except:
            return default

Result = namedtuple("Result", ["data","error"])

def get_parse_updates(logger=None,session=None, ntries=40):
    gotit = False
    count=0
    data = None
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

    #keys = data.keys()
    #if len(keys)>2 or "header" not in keys or "entity" not in keys:
    #    logdebug(logger,keys)
    try:
        return Result((Update(d) for d in data.entity), error=None)
    except Exception as e:
        logdebug(logger, f"Cannot get entity, error: {e}")
        return Result(tuple(),error="EMPTY")

"""    
    if data is None or data.:
        logdebug(logger,"NO PAYLOAD, keys: {}".format(list(keys)))
        return Result(tuple(), "EMPTY")

    return Result((Update(d) for d in data["entity"]), None)
"""

def process_updates(ups_set: Iterable[Update]):
    """
    Transform a set of updates object into a dict for writing
    """
    gen = sorted(ups_set, key=lambda x: x.timest)
    return  [x.to_dict() for x in gen]

def save_updates_file(increm_list: list[dict], outname:Path, logger):
    #print("Saving...", end="")
    t = time.time()
    iomsg.save_msgpack_zstd(outname, increm_list, level=5)
    tsave = time.time()-t
    logger.info(f"Saving updates took {tsave:4.3f} s")

def count_empty_trip(updates: Iterable[Update]):
    return sum(len(x.trip_id)==0 for x in updates)

def last_pattern_timestamp(patts):
    t=-3
    for p in patts:
        if p["timestamp"] > t:
            t = p["timestamp"]
    return t

@final
class Configuration:
    """Configuration constants and settings"""

    def __init__(self,
                 monitor_conf: str,
                 base_name_out: str,
                 out_folder: str,
                 time_sleep: int,
                 hour_cut: tuple[int, int],
                 max_updates: int,
                 hours_remake_sess: float,
                 no_data: bool = False,
                 no_updates_sleep:int = 3,
                 processing_file: str = ""
                 ):
        
        self.MONITOR_CONF = monitor_conf
        self.BASE_NAME_OUT = base_name_out
        self.OUT_FOLDER = out_folder
        self.TIME_SLEEP = time_sleep
        self.HOUR_CUT = hour_cut
        self.MAX_UPDATES = max_updates
        self.HOURS_REMAKE_SESS = hours_remake_sess
        self.no_data = no_data
        self.no_updates_sleep = no_updates_sleep
        self.processing_file = processing_file

@final
class DataSaver:
    def __init__(self, logger: Logger, configdata:Configuration, up_pinger: io_lib.LimitedPinger, gtfs_pinger: io_lib.LimitedPinger):

        self.executor = ThreadPoolExecutor(4)
        self.logger = logger
        self.config = configdata
        self.up_pinger = up_pinger
        self.last_up_t = -1
        self.gtfs_pinger = gtfs_pinger

        #self.patterns_lock = Lock()
        #self.trips_lock = Lock()
        self.patternWriter = DataCollector("patterns", dict())
        self.tripWriter = DataCollector("trips", list())

        self.patterns_future = []
        self.trips_future = []

        self.reset()

        ##file names
        self.outfold = Path(configdata.OUT_FOLDER)
        if not self.outfold.exists():
            self.outfold.mkdir(parents=True)
    
        timenow =  get_time_now()
        self.patterns_fname: Path = io_lib.get_pattern_fname_path(self.outfold, timenow)
        self.trips_fname: Path = io_lib.get_trips_fname_path(self.outfold, timenow)

        if(self.patterns_fname.exists()):
            patterns_down = io_lib.read_json_zstd(self.patterns_fname)
            self.logger.info("Loaded {} patterns".format(len(patterns_down)))
        else:
            self.logger.info("No patterns file")
            patterns_down = {}
        self.patternWriter.set_data(patterns_down)

        #init trips
        if(self.trips_fname.exists()):
            trips_down = io_lib.read_json_zstd(self.trips_fname)
            self.downloaded_tripIds = set(t["gtfsId"] for t in trips_down)
            self.tripWriter.add_written(len(trips_down))
            self.tripWriter.set_data(list(trips_down))
            self.logger.info(f"Loaded {len(self.downloaded_tripIds)} trips")

        else:
            self.logger.info("No trips file")
            self.downloaded_tripIds = set()

        starttime = int(time.time())
        
        self.ts_cut = get_cut_date(configdata.HOUR_CUT).timestamp()
        if self.ts_cut < starttime:
            date_next = get_cut_date(configdata.HOUR_CUT,next_day=True)
            self.logger.info(f"Updating saving date to {date_next}")
            self.ts_cut = date_next.timestamp()

        self.downTracker = ActiveTracker(io_lib.make_filename_now(self.outfold,"log_nodata"))
        fdown = self.downTracker.savefile
        if fdown is not None and fdown.exists():
            self.downTracker.periods = io_lib.read_json_zstd(fdown)
            self.logger.info(f"Loaded {len(self.downTracker.periods)} downtime periods from file {fdown}")
        self.reset_session()
        self.reset_updates()
        self.cycle_count = 0

    def reset(self):
        pass

    def reset_session(self):
        self.logger.info("Remaking session")
        self.m_session = requests.Session()
        self.t_sess = int(time.time())
        

    def reset_updates(self):
        """
        Reset updates and no data tracking, clearing up the data and changing the files name
        """
        self.fin_updates: set[Update] = set()
        self.updates_out = []
        conf = self.config
        self.file_save_ups = io_lib.make_filename(conf.OUT_FOLDER, conf.BASE_NAME_OUT)
        self.logger.info(f"Emptied the updates, changed saving file to {self.file_save_ups}")


    def save_updates(self):
        save_updates_file(self.updates_out, self.file_save_ups, self.logger)

    def save_noupd_log(self):
        io_lib.save_json_zstd(self.downTracker.savefile, self.downTracker.periods,level=5)
    
    def reset_noupd_log_if_needed(self):
        newsavef = io_lib.make_filename_now(self.outfold,"log_nodata")
        if self.downTracker.savefile != newsavef:
            self.downTracker.empty_records()
            self.downTracker.savefile = newsavef
    

    def download_patternInfo(self,patterncode):
        try:
            pattern = matolib.get_pattern_info(patterncode)
            pattern["timestamp"] = int(time.time())
            code = pattern["code"]
            with self.patternWriter.lock: 
                ## use lock
                patterns_down = self.patternWriter.data
                if code not in patterns_down:
                    patterns_down[code] = [pattern]
                else:
                    found = False
                    #h1 = hash(pattern["stops"])
                    for p in patterns_down[code]:
                        check1 = (p["patternGeometry"]["points"] == pattern["patternGeometry"]["points"])
                        check2 = len(p["stops"]) == len(pattern["stops"])
                        if check1 and check2:
                            found = True
                            #copy timestamp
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
        
        gtfsid=f"gtt:{gtfsname}"
        if gtfsid=="gtt:NoneU":
            # in some cases the trip is a text 'None'
            return
        tripelm = {}
        with self.tripWriter.lock:
            if gtfsid in downloadedTrips:
                ## already downloaded
                return
        
        try:
            trip_d = matolib.get_trip_info(gtfsid)
            md = get_time_now()
            tripelm = dict(gtfsId=trip_d["gtfsId"], serviceId=trip_d["serviceId"], headsign=trip_d["tripHeadsign"],
                                routeId=trip_d["route"]["gtfsId"], patternCode=trip_d["pattern"]["code"],
                                patternDate=io_lib.format_date_pattern(md))
            with self.tripWriter.lock:
                tripsDown = self.tripWriter.data
                if gtfsid not in self.downloaded_tripIds:
                    tripsDown.append(tripelm)
                    downloadedTrips.add(gtfsid)
        except Exception as e:
            ### nothing work
            #print(f"Download info for trip {gtfsid},  gtfsid: {gtfsid}"")
            logdebug(self.logger,f"Failed to download data for trip {gtfsid}, route {lineid} error: {e}")
        
        keyPat = "patternCode"
        if keyPat in tripelm:
            patCode = tripelm[keyPat]
            ts = int(time.time())
            with self.patternWriter.lock:
                patternsDown = self.patternWriter.data
                if(patCode not in patternsDown) or (
                    last_pattern_timestamp(patternsDown[patCode])-ts > (2)*3600): ## 8 hours have already passed
                    self.patterns_future.append(
                        self.executor.submit(self.download_patternInfo, patCode)
                    )

        
    def trips_save_check(self, update_file=True):

        with self.tripWriter.lock:
            futures_to_wait = list(self.trips_future)  # copia
        wait(futures_to_wait,timeout=60)
        with self.tripWriter.lock:
            fut= list(filter(lambda x: not x.done(),self.trips_future))
            self.logger.info("We have {} trips to download yet".format(len(fut)))
            self.trips_future = fut

            save_trips = len(self.tripWriter.data) > self.tripWriter.nwritten
            ## update patterns name
            newfile = io_lib.make_filename_now(self.config.OUT_FOLDER, "trips")
            #loginfo(f"Changing trips file: {TRIPS_FNAME}")
            reset_trips = update_file and (newfile != self.trips_fname)

            if save_trips or reset_trips:
                t = time.time()
                tripsSave = self.tripWriter.data
                io_lib.save_json_zstd(self.trips_fname, tripsSave, level=6)
                self.logger.info(f"Saved the trips in {time.time()-t:.3f} s")
                self.tripWriter.set_written(len(tripsSave))
            
            if reset_trips:
                self.tripWriter.data.clear()
                self.tripWriter.set_written(0)
                self.downloaded_tripIds.clear() # = set()
                self.trips_fname = newfile
                self.logger.info(f"Changing trips file: {newfile}")

    def n_patterns_down(self):
        return sum(len(d) for x,d in self.patternWriter.data.items())

    def save_patterns_file_if_needed(self, force:bool = False):
        """
        Actually save the patterns, to be called from inside a pattern lock!!
        """
        npatts = self.n_patterns_down()
        if force or npatts > self.patternWriter.nwritten:
            t = time.time()
            io_lib.save_json_zstd(self.patterns_fname, self.patternWriter.data, level=5)
            self.patternWriter.set_written(npatts)
            self.logger.info(f"Saved {npatts} patterns in {time.time()-t:.3f} s")

    def patterns_save_check(self, update_file=True):
        #global PATTERNS_FUT, PATTERNS_DOWN, OUT_FOLDER

        with self.patternWriter.lock:
            futures_wait = list(self.patterns_future)
        _ =wait(futures_wait, timeout=60)
        with self.patternWriter.lock:
            fut = list(filter(lambda x: not x.done(),self.patterns_future))
            self.logger.info("We have {} patterns to download yet".format(len(fut)))
            self.patterns_future = fut
            
            self.save_patterns_file_if_needed()
            ndown = len(self.patterns_future)
            self.logger.info(f"Still need to download {ndown} patterns")

            newfile = io_lib.make_filename_now(self.config.OUT_FOLDER,"patterns")
            reset_patterns = update_file and (self.patterns_fname != newfile)
            if reset_patterns:
                ## update patterns name
                self.patterns_fname = newfile
                self.logger.info(f"Changing patterns file: {newfile}")
                self.patternWriter.data.clear()

    def get_new_updates_with_data(self):
        """
        Download new updates, if empty, retry many times
        """
        gotnewdata = False
        MAXC  = 15
        cempty = 0
        newresult = None
        
        while gotnewdata is False:
            self.up_pinger.ping_if_needed()
            try:
                newresult = get_parse_updates(self.logger)

                isdown = newresult.error is not None
                self.downTracker.record(isdown)
                if newresult.error == None:
                    gotnewdata = True
                    self.last_up_t = int(time.time())
                    if self.gtfs_pinger != None:
                        self.gtfs_pinger.ping_if_needed()
                elif newresult.error == "TRIALOUT":
                    self.logger.info("Remake session and retry")
                    self.reset_session()
                else:
                    cempty+=1

                    if newresult.error!= "EMPTY": 
                        self.logger.debug("ERROR: "+newresult.error)
                    else: 
                        time.sleep(self.config.no_updates_sleep)
                    diff_lup=int(time.time()-self.last_up_t)
                    if diff_lup > 30:
                        if self.last_up_t >0:
                            msg = "last update: {} ago".format(str(datetime.timedelta(seconds=diff_lup)))
                        else:
                            msg = "No update received yet"
                        self.logger.debug(msg)
                    if cempty >= MAXC:
                        ## exit loop
                        break

            except (requests.exceptions.ConnectionError, requests.exceptions.RequestException):
                self.logger.info("Error, Remake session")
                self.reset_session()
        assert newresult is not None
        return newresult


    def loop_updates_step(self):
        """
        Downloads the new updates, and requests data if needed, only once
        """    
        newres = self.get_new_updates_with_data()
        

        ## find ones that have to be added
        ups_add = set(newres.data).difference(self.fin_updates)
        self.fin_updates = self.fin_updates.union(ups_add)
        ## add missing to list
        self.updates_out.extend(process_updates(ups_add))
        ### add updates tripId
        if not self.config.no_data:
            with self.tripWriter.lock:
                for up in ups_add:
                    if len(up.trip_id) == 0:
                        #self.logger.info(f"Vehicle {up.veh_num} has no trip info")
                        continue
                    self.trips_future.append(
                        self.executor.submit(self.download_tripinfo, up.trip_id, up.route)
                    )

        mtimestamp = int(time.time())
        #mdate = datetime.datetime.today()
        self.cycle_count += 1
        rotate_file_save = mtimestamp > self.ts_cut or len(self.fin_updates) > self.config.MAX_UPDATES
        if self.cycle_count % 10 == 0 or rotate_file_save:
            ## save the updates
            self.save_updates()
            self.save_noupd_log()
        if self.cycle_count % 15 == 0:
            
            datet = datetime.datetime.now()
            ##TRIPS
            self.executor.submit(self.trips_save_check, True)
            ##PATTERNS
            self.executor.submit(self.patterns_save_check, True)


        if rotate_file_save:
            ## launch processing before resetting the file name
        
            pr = self.config.processing_file
            if len(pr)>0:
                self.logger.info(f"Launch processing: {pr} {self.file_save_ups}")
                fut = self.executor.submit(run_script_f, [pr, str(self.file_save_ups)])
            ### UPDATE HOUR TO SAVE
            if mtimestamp > self.ts_cut:
                ### if we're here, it's a new day, basically
                assert get_cut_date(self.config.HOUR_CUT).timestamp() < mtimestamp
                date_next = get_cut_date(self.config.HOUR_CUT,next_day=True)
                self.logger.info(f"Updating saving date to {date_next}")
                self.ts_cut = date_next.timestamp()
                self.save_noupd_log()
                self.reset_noupd_log_if_needed()
                self.trips_save_check(True)
                self.patterns_save_check(True)

            self.reset_updates()
        
        if time.time() - self.t_sess > self.config.HOURS_REMAKE_SESS*3600:
            self.reset_session()

    def print_amount_updates(self):
        num_empty = count_empty_trip(self.fin_updates)
        self.logger.info(f"Num updates: {len(self.fin_updates):6d} (no trips: {num_empty:6d}), trips:{len(self.tripWriter.data):4d}, pat:{self.n_patterns_down():4d}")
