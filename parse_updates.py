# Copyright (C) 2026  Fabio Mazza
# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at https://mozilla.org/MPL/2.0/.

from updatesaver import io_lib, iomsg
from pathlib import Path
import pandas as pd
import argparse
import time
from updatesaver import gtfs_realtime_pb2

argp = argparse.ArgumentParser()
argp.add_argument("folder")
argp.add_argument("--mask", help="glob to use to find files", default="updates_*_protolist.zstd")
argp.add_argument("-o","--fold_out",default="data_proc_df")
argp.add_argument("-f","--force", action="store_true")

args = argp.parse_args()

#ru = Path(args.data_folder)
#flist = ru.glob("updates_*.msgpack.zstd")
#for f in flist:
fold_in = Path(args.folder)

path_save = Path(args.fold_out)
path_save.mkdir(exist_ok=True)

z = list(fold_in.glob(args.mask))
c = 1
for f in z:
    fer = f.name.split(".")
    fname_out = path_save / f"{fer[0]}.parquet"
    cpr = f"{c:3d}/{len(z)}"
    c+=1
    if (not args.force) and fname_out.exists():
        print(f"{cpr}: File {fname_out} exists, skipping {f}")
        continue

    print(f"{cpr}: Processing file {f}")
    t0 = time.time()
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


    fer = f.name.split(".")


    fname_out = path_save / f"{fer[0]}.parquet"
    res.to_parquet(fname_out, compression="zstd")
    ts = time.time() -t0
    print(f"\tDone in {ts:4.3f} seconds")