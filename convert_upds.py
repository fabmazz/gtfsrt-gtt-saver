#!/usr/bin/env python3
# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at https://mozilla.org/MPL/2.0/.
from updatesaver import io_lib, iomsg
from pathlib import Path
import pandas as pd
import argparse

argp = argparse.ArgumentParser()
argp.add_argument("fname")
argp.add_argument("-o","--fold_out",default="updates_df")

args = argp.parse_args()

#ru = Path(args.data_folder)
#flist = ru.glob("updates_*.msgpack.zstd")
#for f in flist:
f = Path(args.fname)
#ru / "updates_202607211258.msgpack.zstd"
uf = iomsg.read_msgpack_zstd(f)

res =pd.DataFrame(uf).drop_duplicates()

path_save = Path(args.fold_out)
path_save.mkdir(exist_ok=True)

fer = f.name.split(".")


fname_out = path_save / f"{fer[0]}.parquet"
res.to_parquet(fname_out, compression="zstd")