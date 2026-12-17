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

import sys
import json
import time
import requests
from typing import Union

from . import gtfs_realtime_pb2 as gtfs_proto


URL =  "https://percorsieorari.gtt.to.it/das_gtfsrt/vehicle_position.aspx"

URL_ARRIVI = "https://percorsieorari.gtt.to.it/das_gtfsrt/trip_update.aspx"


def get_updates(session:Union[requests.Session,None]=None):
    proto_obj = gtfs_proto.FeedMessage()
    if session is not None:
        c = session.get(URL)
    else:
        c = requests.get(URL)
    c.raise_for_status()
    #req = urllib.request.urlopen(URL)
    #data = req.read()
    proto_obj.ParseFromString(c.content)

    return proto_obj

def get_up_obj(url=None,session=None,printout=False):
    if url is None:
        url = URL
    gtfs_realtime = gtfs_proto.FeedMessage()
    if session is not None:
        c = session.get(url)
    else:
        c = requests.get(url)
    #req = urllib.request.urlopen(URL)
    #data = req.read()
    gtfs_realtime.ParseFromString(c.content)

    return gtfs_realtime

def check_update(up):
    mid = up["id"]
    in_id = up["vehicle"]["vehicle"]["id"]
    return mid == in_id
