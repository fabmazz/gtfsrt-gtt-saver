from updatesaver import io_lib, iomsg
from pathlib import Path
import polars as pl
import argparse
import time
from updatesaver import gtfs_realtime_pb2

def process_gtfs_realtime(f:Path):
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

    res =pl.DataFrame(in_data, schema=columns,orient="row")
    return res


def main():
    argp = argparse.ArgumentParser()
    argp.add_argument("folder")
    argp.add_argument("year", type=int,)
    argp.add_argument("month", type=int)
    argp.add_argument("-o","--fold_save",default="")

    argp.add_argument("-f","--force", action="store_true")

    args = argp.parse_args()


    fold_in = Path(args.folder)
    year = int(args.year)
    month = int(args.month)


    fold_save_dfs = Path(args.fold_save) if len(args.fold_save)> 0 else None

    if fold_save_dfs != None:
        fold_save_dfs.mkdir(parents=True, exist_ok=True)


    glob = f"updates_{year:04d}{month:02d}*_protolist.zstd"

    z = list(fold_in.glob(glob))
    c = 1
    alldfs = []
    for f in z:
        #if (not args.force) and fname_out.exists():
        #    print(f"{cpr}: File {fname_out} exists, skipping {f}")
        #    continue
        cpr = f"{c:3d}/{len(z)}"
        c+=1
        print(f"{cpr}: Processing file {f}")
        t0 = time.time()
        res  = process_gtfs_realtime(f)
        ts = time.time() -t0
        print(f"\tDone in {ts:4.3f} seconds")
        alldfs.append(res)

        if fold_save_dfs != None:
            fer = f.name.split(".")
            l = ".".join(fer[:-1])
            fname_out = fold_save_dfs / f"{l}.parquet"
            res.write_parquet(fname_out, compression="zstd", compression_level=10, use_pyarrow=True)



    dfmega = pl.concat(alldfs).unique()

    path_save = Path(f"data_parsed_{year:04d}_{month:02d}")
    path_save.mkdir(exist_ok=True)
    fout = path_save/f"positions_ups_{year:04d}_{month:02d}.parq"

    dfmega.write_parquet(fout, 
        compression="zstd", compression_level=10, use_pyarrow=True)

    print(f"Saved all updates for year {year} month {month} to {fout}")

if __name__=="__main__":
    main()
