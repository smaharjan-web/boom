"""Decoding time per chunk on one core: zstd alone, every column, and the
enrichment columns, for the ZTF sample (one open chunk per object) and Argus
closed chunks.

Usage: bench_decode.py [ARGUS_OBJECTS] [MAX_POINTS]"""

import json
import sys
import time

from bench_argus import SERIES, load_object, objects
from bench_argus import codec as argus_codec
from bench_ztf import ALERT_STORED, FORCED_STORED
from check import setup
from lcchunk import take

ENRICH = {"prv_candidates": ALERT_STORED, "prv_nondetections": ALERT_STORED, "fp_hists": FORCED_STORED}


def best(f, reps=3):
    times = []
    for _ in range(reps):
        t0 = time.perf_counter()
        f()
        times.append(time.perf_counter() - t0)
    return min(times)


def measure(data, codec, blobs, points, want=None):
    n = len(blobs)
    out = {
        "bench": "decode", "data": data, "chunks": n, "points_per_chunk": round(points / n),
        "compressed_kb": sum(map(len, blobs)) / n / 1e3,
        "raw_kb": sum(len(codec.dctx.decompress(b)) for b in blobs) / n / 1e3,
        "zstd_us": best(lambda: [codec.dctx.decompress(b) for b in blobs]) / n * 1e6,
        "decode_us": best(lambda: [codec.decode(b) for b in blobs]) / n * 1e6,
    }
    if want:
        out["decode_enrich_us"] = best(lambda: [codec.decode(b, want) for b in blobs]) / n * 1e6
    out["decode_ns_per_point"] = out["decode_us"] * 1e3 * n / points
    print(json.dumps(out), flush=True)


def main(argus_objects=10, max_points=4096):
    _, objs, codec = setup()
    blobs = [codec.encode(o, "fast")[0] for o in objs.values()]
    points = sum(len(c["jd"][0]) for o in objs.values() for c in o.values())
    measure("ztf", codec, blobs, points, ENRICH)

    ac = argus_codec()
    blobs, points = [], 0
    for o in objects()["objects"][:argus_objects]:
        cols = load_object(o["oid"])
        for s in range(0, len(cols["jd"][0]) - max_points + 1, max_points):
            blobs.append(ac.encode({SERIES.name: take(cols, slice(s, s + max_points))}, "small")[0])
            points += max_points
    measure("argus", ac, blobs, points)


if __name__ == "__main__":
    main(*map(int, sys.argv[1:]))
