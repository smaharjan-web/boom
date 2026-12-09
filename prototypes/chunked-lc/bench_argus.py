"""Argus-like light curves: chunks against a MongoDB time-series collection and
a ClickHouse table, on size, appends and reads.

    bench_argus.py gen OBJECTS MONTHS
    bench_argus.py load chunks NAME MAX_POINTS | ts NAME | ch NAME
    bench_argus.py read KIND NAME
    bench_argus.py append KIND NAME [MAX_POINTS]
    bench_argus.py night NAME CADENCE_S MINUTES COMPACT_EVERY_MIN [KEEP_MIN]
"""

import io
import json
import os
import sys
import time
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
from bson.codec_options import CodecOptions
from bson.raw_bson import RawBSONDocument
from pymongo import MongoClient

from argus_data import SERIES, exposures, light_curve
from lcchunk import OPEN, BufferedStore, Codec, Store, rows, take

WORK = os.environ.get("WORK", "work") + "/argus"
REPEAT_WINDOW = 1 / 24  # alerts resend at most the last hour
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
COLUMNS = [c[0] for c in SERIES.columns]


def db():
    return MongoClient(os.environ["MONGO_URI"])["lcargus"]


def ch(sql, body=b"", fmt_params=None):
    q = {"query": sql, **(fmt_params or {})}
    head = {"X-ClickHouse-User": os.environ["CH_USER"], "X-ClickHouse-Key": os.environ["CH_PASS"]}
    req = urllib.request.Request("http://127.0.0.1:8123/?" + urllib.parse.urlencode(q), data=body, headers=head)
    with urllib.request.urlopen(req) as r:
        return r.read()


def objects():
    with open(f"{WORK}/meta.json") as f:
        return json.load(f)


def load_object(oid):
    z = np.load(f"{WORK}/{oid}.npz", allow_pickle=True)
    return {k: (z[k], None) for k in COLUMNS}


def gen(n_objects, months):
    os.makedirs(WORK, exist_ok=True)
    exp = exposures(months)
    meta = []
    for i in range(n_objects):
        oid = f"ARG{i:06d}"
        cols = light_curve(exp, seed=i)
        np.savez(f"{WORK}/{oid}.npz", **{k: v for k, (v, _) in cols.items()})
        meta.append({"oid": oid, "points": int(len(cols["jd"][0]))})
    nights = sorted(set(np.floor(exp["jd"] - exp["jd"][0]).astype(int).tolist()))
    with open(f"{WORK}/meta.json", "w") as f:
        json.dump({"objects": meta, "nights": len(nights), "last_jd": float(exp["jd"][-1])}, f)
    pts = [m["points"] for m in meta]
    print(f"{n_objects} objects x {months} months: {sum(pts):,} points, {min(pts):,}-{max(pts):,} per object")


def codec():
    return Codec([SERIES])


def nightly(cols):
    """The object's points split by night."""
    night = np.floor(cols["jd"][0] - 2461000.5).astype(int)
    edges = np.flatnonzero(np.r_[True, night[1:] != night[:-1], True])
    return [take(cols, slice(a, b)) for a, b in zip(edges[:-1], edges[1:])]


# -- loading -----------------------------------------------------------------


def load_chunks(name, max_points):
    """Appends each night as it ends: per night, every object's points."""
    store = Store(Store.create(db(), name), codec(), max_points=max_points, repeat_window=REPEAT_WINDOW)
    meta = objects()["objects"]
    per = {m["oid"]: nightly(load_object(m["oid"])) for m in meta}
    t = time.time()
    for night in range(max(len(v) for v in per.values())):
        batch = {o: {"phot": nights[night]} for o, nights in per.items() if night < len(nights)}
        store.append(batch)
    print(f"loaded in {time.time()-t:.0f} s")


def ts_docs(oid, cols, lo=0, hi=None):
    jd = cols["jd"][0][lo:hi]
    ms = np.round((jd - 2440587.5) * 86400000).astype(np.int64)
    vals = {k: cols[k][0][lo:hi].tolist() for k in COLUMNS if k != "band"}
    out = []
    for i, m in enumerate(ms.tolist()):
        d = {"t": EPOCH + timedelta(milliseconds=m), "o": oid}
        for k in vals:
            d[k] = vals[k][i]
        d["band"] = "g"
        out.append(d)
    return out


def load_ts(name):
    d = db()
    d.drop_collection(name)
    d.create_collection(name, timeseries={"timeField": "t", "metaField": "o", "granularity": "seconds"})
    coll = d[name]
    t = time.time()
    for m in objects()["objects"]:
        cols = load_object(m["oid"])
        n = rows(cols)
        for lo in range(0, n, 50_000):
            coll.insert_many(ts_docs(m["oid"], cols, lo, lo + 50_000), ordered=False)
    print(f"loaded in {time.time()-t:.0f} s")


CH_SCHEMA = """objectId String,
    jd Float64 CODEC(Delta, ZSTD(3)),
    flux Float32 CODEC(ZSTD(3)),
    flux_err Float32 CODEC(ZSTD(3)),
    zp Float32 CODEC(ZSTD(3)),
    airmass Float32 CODEC(Delta, ZSTD(3)),
    fwhm Float32 CODEC(ZSTD(3)),
    sky Float32 CODEC(ZSTD(3)),
    flags Int32 CODEC(ZSTD(3)),
    exposure_id Int64 CODEC(Delta, ZSTD(3)),
    band LowCardinality(String)"""


def load_ch(name):
    ch(f"CREATE DATABASE IF NOT EXISTS lcargus")
    ch(f"DROP TABLE IF EXISTS lcargus.{name} SYNC")
    ch(f"CREATE TABLE lcargus.{name} ({CH_SCHEMA}) ENGINE = MergeTree ORDER BY (objectId, jd) "
       f"SETTINGS index_granularity = 1024, min_compress_block_size = 8192")
    t = time.time()
    for m in objects()["objects"]:
        cols = load_object(m["oid"])
        tb = pa.table({"objectId": [m["oid"]] * rows(cols), **{k: cols[k][0] for k in COLUMNS}})
        buf = io.BytesIO()
        pq.write_table(tb, buf)
        ch(f"INSERT INTO lcargus.{name} FORMAT Parquet", buf.getvalue())
    ch(f"OPTIMIZE TABLE lcargus.{name} FINAL")
    print(f"loaded in {time.time()-t:.0f} s")


def size(kind, name):
    total = sum(m["points"] for m in objects()["objects"])
    if kind == "ch":
        b = int(ch(f"SELECT sum(bytes_on_disk) FROM system.parts WHERE active AND database = 'lcargus' AND table = '{name}'"))
    else:
        db().client.admin.command("fsync")  # storageSize counts only checkpointed blocks
        s = db().command("collStats", name)
        b = s["storageSize"] + s["totalIndexSize"]
    out = {"kind": kind, "name": name, "points": total, "bytes": b, "bytes_per_point": round(b / total, 2)}
    if kind == "chunks":
        docs = db()[name]
        out["chunks"] = docs.count_documents({})
        biggest = next(docs.aggregate([{"$project": {"s": {"$bsonSize": "$$ROOT"}}}, {"$sort": {"s": -1}}, {"$limit": 1}]))
        out["largest_chunk_bytes"] = biggest["s"]
    print(json.dumps(out))


# -- reads -------------------------------------------------------------------


SCENARIOS = {  # (objects per read, days back; None for all history)
    "one_full": (1, None),
    "one_30d": (1, 30),
    "batch50_night": (50, 1),
    "batch50_30d": (50, 30),
}


def reader(kind, name):
    """A function of (objectIds, since) giving (points, seconds in the database)."""
    if kind == "chunks":
        store = Store(db()[name], codec())

        def c(oids, since):
            before = store.db_seconds
            n = sum(rows(v["phot"]) for v in store.read(oids, since=since).values())
            return n, store.db_seconds - before
        return c
    if kind == "ts":
        # Raw documents: the count needs no decoding, which would be Python's cost.
        coll = db().with_options(codec_options=CodecOptions(document_class=RawBSONDocument))[name]

        def f(oids, since):
            q = {"o": {"$in": oids}}
            if since is not None:
                q["t"] = {"$gte": EPOCH + timedelta(days=since - 2440587.5)}
            t = time.perf_counter()
            n = len(list(coll.find(q, {"_id": 0}).sort([("o", 1), ("t", 1)])))
            return n, time.perf_counter() - t
        return f

    def g(oids, since):
        t = time.perf_counter()
        body = ch(f"SELECT * FROM lcargus.{name} WHERE objectId IN {{oids:Array(String)}} AND jd >= {{since:Float64}} "
                  f"ORDER BY objectId, jd FORMAT RowBinary",
                  fmt_params={"param_oids": "[" + ",".join(f"'{o}'" for o in oids) + "]",
                              "param_since": repr(float(since if since is not None else 0.0))})
        assert len(body) % 56 == 0, len(body)
        return len(body) // 56, time.perf_counter() - t  # RowBinary: 10 B objectId, 44 B of numbers, 2 B band
    return g


def read(kind, name, reps=5):
    meta = objects()
    oids = [m["oid"] for m in meta["objects"]]
    last = meta["last_jd"]
    f = reader(kind, name)
    rng = np.random.default_rng(3)
    for sc, (n, days) in SCENARIOS.items():
        n = min(n, len(oids))
        since = None if days is None else last - days
        f(list(rng.choice(oids, n, replace=False)), since)  # warm up
        times, spent, pts = [], [], 0
        for _ in range(reps):
            pick = list(rng.choice(oids, n, replace=False))
            t = time.perf_counter()
            k, d = f(pick, since)
            times.append(time.perf_counter() - t)
            spent.append(d)
            pts += k
        med = float(np.median(times))
        print(json.dumps({"read": kind, "name": name, "scenario": sc, "median_ms": round(1000 * med, 1),
                          "db_median_ms": round(1000 * float(np.median(spent)), 1),
                          "points": pts // reps, "points_per_s": round(pts / reps / med)}))


# -- appends -----------------------------------------------------------------


def append(kind, name, max_points=4096, exposures_n=30):
    """The next night's first exposures at 60 s cadence: one point per object each."""
    meta = objects()
    oids = [m["oid"] for m in meta["objects"]]
    last = {o: load_object(o) for o in oids}
    rng = np.random.default_rng(9)
    start = meta["last_jd"] + 0.5
    if kind == "chunks":
        store = Store(db()[name], codec(), max_points=max_points, repeat_window=REPEAT_WINDOW)
    elif kind == "ts":
        coll = db()[name]
    times, spent = [], []
    for e in range(exposures_n):
        jd = start + e * 60 / 86400
        pts = {}
        for o in oids:
            c = last[o]
            i = rng.integers(0, rows(c))
            p = {k: (np.array([c[k][0][i]]), None) for k in COLUMNS}
            p["jd"] = (np.array([jd]), None)
            pts[o] = p
        t = time.perf_counter()
        if kind == "chunks":
            before = store.db_seconds
            store.append({o: {"phot": p} for o, p in pts.items()})
        elif kind == "ts":
            coll.insert_many([d for o, p in pts.items() for d in ts_docs(o, p)], ordered=False)
        else:
            tb = pa.table({"objectId": list(pts), **{k: np.concatenate([p[k][0] for p in pts.values()]) for k in COLUMNS}})
            buf = io.BytesIO()
            pq.write_table(tb, buf)
            ch(f"INSERT INTO lcargus.{name} FORMAT Parquet", buf.getvalue())
        times.append(time.perf_counter() - t)
        spent.append(store.db_seconds - before if kind == "chunks" else times[-1])
    med = float(np.median(times))
    print(json.dumps({"append": kind, "name": name, "objects": len(oids), "max_points": max_points,
                      "median_ms": round(1000 * med, 1), "db_median_ms": round(1000 * float(np.median(spent)), 1),
                      "ms_per_point": round(1000 * med / len(oids), 3)}))


# -- a night through the append buffer ----------------------------------------


NIGHT_READS = {"one_full": (1, None), "batch50_night": (1 << 30, 1), "batch50_30d": (1 << 30, 30)}


def night(name, cadence, minutes, every, keep=None, max_points=4096):
    """One exposure every `cadence` s for `minutes`, appended to a copy of NAME.

    every > 0: through the buffer, compacting every `every` minutes and leaving
    the last `keep` minutes buffered; every == 0: straight into the chunks. Reads
    run before and after each compaction (every 30 minutes when direct)."""
    meta = objects()
    oids = [m["oid"] for m in meta["objects"]]
    src = {o: load_object(o) for o in oids}
    rng = np.random.default_rng(11)
    d = db()
    target = f"night_{cadence}_{every}"
    d[name].aggregate([{"$out": target}])
    store = Store(d[target], codec(), max_points=max_points, repeat_window=REPEAT_WINDOW)
    bs = BufferedStore(store, BufferedStore.create_buffer(d, target)) if every else None
    n_exp = int(minutes * 60 / cadence)
    per_compaction = int((every or 30) * 60 / cadence)
    start = meta["last_jd"] + 0.5
    app, app_db, comp, comp_db, moved = [], [], [], [], []
    reads = {"full": {k: [] for k in NIGHT_READS}, "after": {k: [] for k in NIGHT_READS}}
    buf_bytes = None

    def spent():
        return store.db_seconds + (bs.db_seconds if bs else 0.0)

    def read_all(now, when):
        r = bs or store
        for sc, (n, days) in NIGHT_READS.items():
            pick = list(rng.choice(oids, min(n, len(oids)), replace=False))
            t = time.perf_counter()
            r.read(pick, since=None if days is None else now - days)
            reads[when][sc].append(time.perf_counter() - t)

    for e in range(n_exp):
        now = start + e * cadence / 86400
        batch = {}
        for o in oids:
            c = src[o]
            i = rng.integers(0, rows(c))
            p = {k: (c[k][0][i:i + 1], None) for k in COLUMNS}
            p["jd"] = (np.array([now]), None)
            batch[o] = {"phot": p}
        before, t = spent(), time.perf_counter()
        (bs or store).append(batch)
        app.append(time.perf_counter() - t)
        app_db.append(spent() - before)
        if (e + 1) % per_compaction == 0:
            read_all(now, "full")
            if bs:
                if buf_bytes is None:
                    buf_bytes = d.command("collStats", target + "_buf")["avgObjSize"]
                before, t = spent(), time.perf_counter()
                k, _, _ = bs.compact(None if keep is None else now - keep / 1440)
                comp.append(time.perf_counter() - t)
                comp_db.append(spent() - before)
                moved.append(k)
                read_all(now, "after")
    ms = lambda v: round(1000 * float(np.median(v)), 1) if v else None
    total = sum(app) + sum(comp)
    out = {"night": "buffer" if every else "direct", "cadence_s": cadence, "minutes": minutes,
           "compact_every_min": every, "keep_min": keep, "objects": len(oids), "exposures": n_exp,
           "append_median_ms": ms(app), "append_p90_ms": round(1000 * float(np.percentile(app, 90)), 1),
           "append_db_median_ms": ms(app_db), "compactions": len(comp), "compaction_median_ms": ms(comp),
           "compaction_db_median_ms": ms(comp_db), "points_per_compaction": int(np.median(moved)) if moved else None,
           "ms_per_exposure": round(1000 * total / n_exp, 2), "buffer_bytes_per_point": buf_bytes,
           **{f"read_{w}_{sc}_ms": ms(v) for w, r in reads.items() for sc, v in r.items() if v}}
    print(json.dumps(out), flush=True)
    d.drop_collection(target)
    d.drop_collection(target + "_buf")


if __name__ == "__main__":
    cmd, *a = sys.argv[1:]
    if cmd == "gen":
        gen(int(a[0]), int(a[1]))
    elif cmd == "load":
        {"chunks": lambda: load_chunks(a[1], int(a[2])), "ts": lambda: load_ts(a[1]), "ch": lambda: load_ch(a[1])}[a[0]]()
        size(a[0], a[1])
    elif cmd == "size":
        size(a[0], a[1])
    elif cmd == "read":
        read(a[0], a[1])
    elif cmd == "append":
        append(a[0], a[1], int(a[2]) if len(a) > 2 else 4096)
    elif cmd == "night":
        night(a[0], float(a[1]), float(a[2]), float(a[3]), float(a[4]) if len(a) > 4 else None)
