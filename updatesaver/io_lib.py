"""
Copyright (C) 2026 Fabio Mazza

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

import json
import gzip
import io
import zstandard
import requests
import time
import datetime
from pathlib import Path,PurePath

def read_json(f, mode="r"):
    with open(f,mode) as io:
        data = json.load(io)
    return data

def ping_url(URL):
    requests.get(URL)
 
def save_json_gzip(fpath, obj):
    with gzip.open(fpath, "wt") as f:
        json.dump(obj, f, indent=2)

def save_json_zstd(fpath, obj, level=10):
    cctx = zstandard.ZstdCompressor(threads=-1,level=level)
    with open(fpath, "wb") as f:
        with cctx.stream_writer(f) as compressor:
            wr = io.TextIOWrapper(compressor, encoding='utf-8')
            json.dump(obj, wr)
            wr.flush()
            wr.close()

def read_json_zstd(f):
    decomp = zstandard.ZstdDecompressor()
    with open(f,mode="rb") as f:
        with decomp.stream_reader(f) as st:
            dat=json.load(st)
    return dat

def format_date_twodays(date):
    day_p = date.day if date.day % 2 == 1 else date.day-1
    return f"{date.year}{date.month:02d}{day_p:02d}"

def update_set_outage_date(log_nodata, last_tup, current_time):
    append = False
    if (len(log_nodata) ==0):
        append = True
    elif log_nodata[-1]["time_from"] == last_tup:
        log_nodata[-1]["time_to"] = current_time
        ## DO NOT APPEND
        append = False
    else:
        append = True
    
    if append:
        log_nodata.append({"time_from": last_tup, "time_to":current_time})

class LimitedPinger:
    def __init__(self, url_ping, min_time) -> None:
        self.URL = url_ping
        self.lastping = -1
        self.min_time = min_time
    
    def ping_if_needed(self, force=False):
        if self.URL == None or self.URL == "":
            ## do nothing
            return
        ping = force
        mtime = int(time.time())
        if not ping:
            ping = (mtime-self.lastping) > self.min_time
        if ping:
            #print("Ping URL")
            requests.get(self.URL)
            self.lastping = mtime

format_date = lambda date : f"{date.year}{date.month:02d}{date.day:02d}{date.hour:02d}{date.minute:02d}"
format_date_day =  lambda date : f"{date.year}{date.month:02d}{date.day:02d}"
format_date_halfmonth =  lambda date : f"{date.year}{date.month:02d}00" if date.day < 15 else f"{date.year}{date.month:02d}15"
format_date_sec = lambda date : f"{date.year}{date.month:02d}{date.day:02d}{date.hour:02d}{date.minute:02d}{date.second:02d}"
def format_date_monthweek(date:datetime.datetime):
    date_part = date.strftime('%Y%m')
    iso_year, iso_week, _ = date.isocalendar()
    return f"{date_part}_w{iso_week}"

format_date_month = lambda date: date.strftime('%Y%m')
format_date_pattern = format_date_halfmonth
get_patterns_fname = lambda dt: f"patterns_{format_date_pattern(dt)}.json.zstd"
get_pattern_fname_path = lambda outfold, dt: outfold/ get_patterns_fname(dt)

get_trips_fname = lambda dt: f"trips_{format_date_twodays(dt)}.json.zstd"
get_trips_fname_path = lambda outfold,dt: outfold/ get_trips_fname(dt)

repath = lambda x: x if isinstance(x, PurePath) else Path(x)

def make_filename_time(outfold, kind, datet):
    if kind =="trips":
        outname = Path(outfold)/get_trips_fname(datet)
    elif kind =="patterns":
        outname = Path(outfold) / get_patterns_fname(datet)
    elif kind == "log_nodata":
        outname = Path(outfold) / Path(f"log_nodata_{format_date_month(datet)}.json.zstd")
    else:
        raise ValueError(f"kind {kind} not recognised")
    return outname

def make_filename_now(outfold, kind):
    return make_filename_time(outfold, kind, datetime.datetime.now())

def make_filename(outfold, basename_out, kind="updates"):
    this_date = datetime.datetime.now()
    if kind =="updates":
        outname = outfold / Path(basename_out.format(format_date(this_date)))
    else:
        raise ValueError(f"kind {kind} not recognised")
    return outname