#!/usr/bin/env python3
# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at https://mozilla.org/MPL/2.0/.
from updatesaver import io_lib, iomsg
from pathlib import Path
import pandas as pd
import argparse
from updatesaver import gtfs_realtime_pb2

argp = argparse.ArgumentParser()
argp.add_argument("fname")
argp.add_argument("-o","--fold_out",default="data_proc_df")

args = argp.parse_args()

#ru = Path(args.data_folder)
#flist = ru.glob("updates_*.msgpack.zstd")
#for f in flist:
f = Path(args.fname)
#ru / "updates_202607211258.msgpack.zstd"
#data = list
"""dat = up_data.vehicle
        tripdat = dat.trip
        self.timest: int = dat.timestamp
        self.veh_num: str = dat.vehicle.label
        self.route: str =  tripdat.route_id
        ### new thing: trip_id is sometimes not given
        self.trip_id: str = tripdat.trip_id if tripdat.HasField("trip_id") else ""
        #self.start_date

        self.proto = dat
        
        prot = VehicleUpdate()
        prot.route_id = tripdat.route_id
        prot.timestamp = dat.timestamp
        prot.veh = self.veh_num
        prot.schedule_relationship = tripdat.schedule_relationship

        for k in ["start_time","start_date"]:
            setattr(prot, k,
             getattr(tripdat, k) if tripdat.HasField(k) else "")
        pos = dat.position
        #for el in ["latitude","longitude","bearing"]:
        #    setattr(prot, k, getattr(pos, el))
        prot.latitude = pos.latitude
        prot.longitude = pos.longitude
        prot.bearing = pos.bearing
"""
in_data = []
#alldata = list(io_lib.read_protobuf_zstd(f, gtfs_realtime_pb2.VehiclePosition))
columns = [
    "timestamp",
    "veh",
    "route_id","trip_id",
    'start_time', 'start_date',
    "latitude","longitude","bearing",
    'schedule_relationship',
]
for up in io_lib.read_protobuf_zstd(f, gtfs_realtime_pb2.VehiclePosition):
    tripdat = up.trip
    pos = up.position
    in_data.append((up.timestamp,
        up.vehicle.label,
        tripdat.route_id,
        tripdat.trip_id if tripdat.HasField("trip_id") else "",
        tripdat.start_time,
        tripdat.start_date,
        pos.latitude,
        pos.longitude,
        pos.bearing,
        tripdat.schedule_relationship
    ))

res =pd.DataFrame(in_data, columns=columns).drop_duplicates()

path_save = Path(args.fold_out)
path_save.mkdir(exist_ok=True)

fer = f.name.split(".")


fname_out = path_save / f"{fer[0]}.parquet"
res.to_parquet(fname_out, compression="zstd")