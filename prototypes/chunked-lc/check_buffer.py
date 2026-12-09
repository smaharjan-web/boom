"""Lossless check of the append buffer: Argus-like objects fed one minute of
exposures at a time, each alert resending the last five minutes, compacted on a
timer, and read back against the truth before and after each compaction.

    check_buffer.py OBJECTS NIGHTS
"""

import os
import sys
import time

import numpy as np
from pymongo import MongoClient

from argus_data import JD0, SERIES, exposures, light_curve
from check import same
from lcchunk import BufferedStore, Codec, Store, take

MINUTE = 1 / 1440
RESEND = 5 * MINUTE
REPEAT_WINDOW = 1 / 24


def mismatches(got, truth, since=None):
    bad = 0
    for oid, cols in truth.items():
        if since is not None:
            cols = take(cols, cols["jd"][0] >= since)
        have = got.get(oid, {}).get("phot")
        if have is None:
            bad += len(cols["jd"][0]) > 0
            continue
        bad += sum(not same(v, have[k]) for k, v in cols.items())
    return bad


def run(curves, nights, max_points, compact_every, keep):
    """keep: minutes of points each compaction leaves in the buffer (None moves all)."""
    db = MongoClient(os.environ["MONGO_URI"])["lcargus"]
    name = f"check_buf_{max_points}"
    chunks, buf = BufferedStore.create(db, name)
    bs = BufferedStore(Store(chunks, Codec([SERIES]), max_points=max_points, repeat_window=REPEAT_WINDOW), buf)
    bad = checks = repeats = moved = closed = 0
    t0 = time.time()
    step = 0

    def check(now):
        nonlocal bad, checks
        truth = {o: take(c, c["jd"][0] <= now) for o, c in curves.items()}
        bad += mismatches(bs.read(list(curves)), truth)
        bad += mismatches(bs.read(list(curves), since=now - 1 / 24), truth, now - 1 / 24)
        checks += 2

    for night in range(nights):
        start = JD0 + night + 0.05
        for m in range(1, 601):
            now = start + m * MINUTE
            batch = {}
            for o, c in curves.items():
                jd = c["jd"][0]
                lo, hi = np.searchsorted(jd, [now - MINUTE - RESEND, now], side="right")
                if hi > lo:
                    batch[o] = {"phot": take(c, slice(lo, hi))}
            if not batch:
                continue
            step += 1
            repeats += bs.append(batch)
            if step == 500:
                # A compaction that wrote its chunks but died before deleting from the buffer.
                bs.store.append(bs._tables(list(bs.buf.find())))
            if step % 97 == 0:
                check(now)
            if m % compact_every == 0:
                check(now)
                k, _, c = bs.compact(None if keep is None else now - keep * MINUTE)
                moved, closed = moved + k, closed + c
                check(now)
    k, _, c = bs.compact()
    moved, closed = moved + k, closed + c
    check(now)
    left = bs.buf.count_documents({})
    chunks = bs.store.coll.count_documents({})
    print(f"max_points {max_points}, compact every {compact_every} min, keep {keep} min: {checks} reads checked, "
          f"{bad} mismatched columns, {repeats:,} repeats dropped by the buffer, {moved:,} points moved, "
          f"{closed} chunks closed, {chunks} chunk documents, {left} left in the buffer, {time.time()-t0:.0f} s",
          flush=True)
    db.drop_collection(name)
    db.drop_collection(name + "_buf")
    return bad == 0 and left == 0


if __name__ == "__main__":
    n_objects, nights = int(sys.argv[1]), int(sys.argv[2])
    exp = exposures(1)
    keep = exp["night"] < nights
    exp = {k: v[keep] for k, v in exp.items()}
    curves = {f"ARG{i:06d}": light_curve(exp, seed=i) for i in range(n_objects)}
    pts = sum(len(c["jd"][0]) for c in curves.values())
    print(f"{n_objects} objects, {nights} nights, {pts:,} points", flush=True)
    ok = run(curves, nights, max_points=256, compact_every=30, keep=None)
    ok &= run(curves, nights, max_points=4096, compact_every=15, keep=10)
    sys.exit(0 if ok else 1)
