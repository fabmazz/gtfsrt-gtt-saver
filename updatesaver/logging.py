"""
Copyright (C) 2025-2026 Fabio Mazza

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

import logging
import logging.handlers
from pathlib import Path
import sys
import os
from typing import final, Union

from . import io_lib

import time
import subprocess


def setup_logging(journal=False, logfile=""):
    
    newLogger = logging.getLogger("gtt_gtfs_updates")
    newLogger.setLevel(logging.DEBUG)

    fmtr = logging.Formatter(fmt='%(asctime)s -- %(message)s', datefmt="%Y-%m-%d %H:%M:%S")
    if journal:
        from systemd.journal import JournalHandler
        jhandler = JournalHandler(SYSLOG_IDENTIFIER="gttGtfsUpdatesSaver")
        jhandler.setLevel(logging.INFO)
        newLogger.addHandler(jhandler)
   
    handler = logging.StreamHandler()
    handler.setLevel(logging.DEBUG)
    handler.setFormatter(fmtr)
    
    newLogger.addHandler(handler)
    if logfile != "":
        h2 = logging.handlers.RotatingFileHandler(logfile,maxBytes=3*1024*1024,backupCount=100,)
        h2.setLevel(logging.DEBUG)
        h2.setFormatter(fmtr)
        newLogger.addHandler(h2)

    return newLogger

@final
class RemoteMonitor:
    def __init__(self, monitor_conf_file: Union[str,Path], logger: logging.Logger) -> None:
        URL_ping = ""
        URL_gtfs = ""
        try:
            conf_monitor = io_lib.read_json(monitor_conf_file)
            URL_ping = conf_monitor.get("url_ping", "")
            URL_gtfs = conf_monitor.get("url_gtt_gtfs_ping","")
        except FileNotFoundError as e:
            logger.info("Cannot load configuration from file, error:"+str(e))
            if URL_ping == "":
                z= os.getenv("MNTR_URL_SERVICE")
                if z:
                    URL_ping = z
                    logger.info("--- Got URL for service ping from environment ----")

            if URL_gtfs == "":
                z= os.getenv("MNTR_URL_GTFS")
                if z:
                    URL_gtfs = z
                    logger.info("--- Got URL for gtfs ping from environment ----")

        if URL_ping != "":
            self.up_pinger = io_lib.LimitedPinger(URL_ping,4*60)
            self.up_pinger.ping_if_needed()
            logger.info("Started pinger for service")
        else:
            self.up_pinger = None
        if URL_gtfs != "":
            self.gtfs_up_pinger = io_lib.LimitedPinger(URL_gtfs, 2*60)
            logger.info("Started pinger for GTFS data")
        else:
            self.gtfs_up_pinger = None


class ActiveTracker:
    def __init__(self,savefile: Union[Path,None]=None) -> None:
        self.periods = []
        self.current_start = -1
        self.savefile =savefile

    def record(self, isactive: bool):
        ts = int(time.time())

        if isactive:
            if self.current_start < 0:
                self.current_start = ts

        else:
            # not active, record end time
            if self.current_start >= 0:
                self.periods.append({"t_start": self.current_start, "t_end": ts})
                self.current_start = -1
    
    def empty_records(self):
        self.periods = []

def run_script_f(cmd, timeout: Union[float,None]=None):
    # text=True = decode; bufsize=1 favorisce streaming riga-per-riga
    python_ex = sys.executable
    p = subprocess.run([python_ex, *cmd],timeout=timeout)

