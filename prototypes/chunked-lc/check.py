"""Lossless checks: the codec on every sample object, and the store after an
alert replay against the sample with repeats of a jd collapsed."""

import os
import sys
import time

import numpy as np
from pymongo import MongoClient

from lcchunk import Codec, Store, take
from ztf_data import alerts, cached, choose_codecs, load_tables, per_object, train_codec

WORK = os.environ.get("WORK", "work")


def same(a, b):
    """Columns equal bit for bit, null slots ignored."""
    (va, oa), (vb, ob) = a, b
    if len(va) != len(vb):
        return False
    ka = np.ones(len(va), bool) if oa is None else oa
    kb = np.ones(len(vb), bool) if ob is None else ob
    if not np.array_equal(ka, kb):
        return False
    va, vb = np.asarray(va)[ka], np.asarray(vb)[kb]
    if va.dtype.kind == "f":
        return np.array_equal(va.view(f"u{va.itemsize}"), vb.astype(va.dtype).view(f"u{va.itemsize}"))
    return np.array_equal(va, vb)


def first_per_jd(cols):
    _, i = np.unique(cols["jd"][0], return_index=True)
    return take(cols, i)


def setup():
    os.makedirs(WORK, exist_ok=True)
    tables = cached(f"{WORK}/tables.pkl", load_tables)
    objs = per_object(tables)
    def train():
        c = train_codec(choose_codecs(tables), objs)
        return c.series, c.dictionary
    series, dictionary = cached(f"{WORK}/codec.pkl", train)
    return tables, objs, Codec(series, dictionary)


def check_codec(objs, codec):
    t = time.time()
    raw = comp = bad = 0
    for oid, chunk in objs.items():
        blob, n = codec.encode(chunk, "fast")
        raw += n
        comp += len(blob)
        back = codec.decode(blob)
        for name, cols in chunk.items():
            for col, v in cols.items():
                if not same(v, back[name][col]):
                    bad += 1
                    print("MISMATCH", oid, name, col)
    print(f"codec: {len(objs)} objects, {bad} mismatched columns, {raw/1e6:.1f} MB encoded, "
          f"{comp/1e6:.1f} MB compressed, {time.time()-t:.1f} s")
    return bad == 0


def check_store(objs, codec, max_points):
    db = MongoClient(os.environ["MONGO_URI"])["lcchunk"]
    store = Store(Store.create(db, f"check_{max_points}"), codec, max_points=max_points)
    keys = sorted(objs)[:int(os.environ.get("SUBSET", len(objs)))]
    objs = {k: objs[k] for k in keys}
    replay = alerts(objs)
    t = time.time()
    closed = 0
    for i in range(0, len(replay), 100):
        batch = {}
        for _, oid, payload in replay[i:i + 100]:
            mine = batch.setdefault(oid, {})
            for k, v in payload.items():
                mine[k] = v if k not in mine else _cat(mine[k], v)
        closed += store.append(batch)[1]
    print(f"replay: {len(replay)} alerts in {time.time()-t:.1f} s, {closed} chunks closed", flush=True)
    bad = 0
    keys = list(objs)
    for i in range(0, len(keys), 1000):
        got = store.read(keys[i:i + 1000])
        for oid in keys[i:i + 1000]:
            for name, cols in objs[oid].items():
                want = first_per_jd(cols)
                have = got[oid].get(name)
                for col, v in want.items():
                    if have is None or not same(v, have[col]):
                        bad += 1
                        if bad < 10:
                            print("MISMATCH", oid, name, col)
    print(f"store max_points={max_points}: {bad} mismatched columns")
    return bad == 0


def _cat(a, b):
    from lcchunk import concat
    return concat([a, b])


if __name__ == "__main__":
    tables, objs, codec = setup()
    ok = check_codec(objs, codec)
    for mp in map(int, sys.argv[1:]):
        ok &= check_store(objs, codec, mp)
    sys.exit(0 if ok else 1)
