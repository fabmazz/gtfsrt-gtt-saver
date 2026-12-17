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

import argparse
from pathlib import Path
import signal
import sys

from updatesaver import  gtt_updates
import updatesaver.io_lib as io_lib, updatesaver.iomsg as iomsg
import updatesaver.matolib as matolib
import updatesaver.logging as mlog
from updatesaver import updates

import time

CONFIG = updates.Configuration(
        monitor_conf = "monitoring.json",
        base_name_out= "updates_{}_protolist.zstd",
        out_folder= "data",
        time_sleep  = 3,
        hour_cut = (3, 45),
        max_updates = 100_000,
        hours_remake_sess = 0.6,
        no_updates_sleep=4,
        processing_file="convert_upds.py"
)


### EXIT WITH SYSTEMD
def handle_exit(sig, frame):
    raise SystemExit()

signal.signal(signal.SIGTERM, handle_exit)


def create_mparser():

    parser = argparse.ArgumentParser("Updater saver")

    parser.add_argument("--debug", action="store_true")
    parser.add_argument("--no-data", action="store_true",dest="no_data", help="Do not download additional data")
    parser.add_argument("-j","--journal", dest="journal",action="store_true", help="Save log with systemd journal")
    parser.add_argument("-lf","--logfile", dest="logfile", default="", help="File to save log to")
    parser.add_argument("--save-folder", default="data", dest="savefolder", help="Folder where to save the raw data to")

    return parser


def main(argv):

    parser=create_mparser()

    args = parser.parse_args(argv[1:])

    mlogger = mlog.setup_logging(args.journal, args.logfile)
    mlogger.info("Starting up...")

    reMonitor = mlog.RemoteMonitor(CONFIG.MONITOR_CONF, mlogger)

    CONFIG.no_data = args.no_data
    save_folder = str(args.savefolder)
    CONFIG.data_folder = save_folder
    if CONFIG.no_data:
        mlogger.info("Will not download additional data on trips")

    SAVER = updates.DataSaver(mlogger, CONFIG, reMonitor.up_pinger, reMonitor.gtfs_up_pinger)

    try:
        
        while True:

            SAVER.loop_updates_step()
        
            SAVER.print_amount_updates()

            time.sleep(CONFIG.TIME_SLEEP)

    except (KeyboardInterrupt, SystemExit):
        mlogger.info("Have to shutdown, saving files, please wait")
        #save_updates_file(UPDATES_OUT, FILE_SAVE)
        SAVER.save_updates()
        SAVER.save_noupd_log()
        #io_lib.save_json_zstd(LOG_NO_DATA_FILE, LOG_NO_DATA, level=5)
        #save_trips_need(TRIPS_FNAME)
        mlogger.info("Saving trips and patterns if needed")
        SAVER.trips_save_check(update_file=False)
        SAVER.patterns_save_check(update_file=False)
        mlogger.info("All done")
    #print([hash(l) for l in v])


if __name__ == '__main__':
    main(sys.argv)