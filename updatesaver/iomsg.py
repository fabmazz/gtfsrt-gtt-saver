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


import msgpack
import zstandard as zstd

def save_msgpack_zstd(fpath, obj, level=10):
    try:
        cctx = zstd.ZstdCompressor(threads=-1,level=level)
        with open(fpath, "wb") as f:
            with cctx.stream_writer(f) as cmp:
                msgpack.dump(obj, cmp)

        return True
    except Exception as e:
        print(f"Cannot save file in {fpath}, error: {e}")
        return False

def read_msgpack_zstd(f):
    decomp = zstd.ZstdDecompressor()
    with open(f,mode="rb") as f:
        with decomp.stream_reader(f) as st:
            dat=msgpack.load(st)
    return dat