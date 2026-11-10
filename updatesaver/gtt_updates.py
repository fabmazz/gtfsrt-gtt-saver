"""
Copyright (C) 2022  Fabio Mazza
This Source Code Form is subject to the terms of the Mozilla Public
License, v. 2.0. If a copy of the MPL was not distributed with this
file, You can obtain one at https://mozilla.org/MPL/2.0/.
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
