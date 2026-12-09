"""ZTF light curves: reads and writes against chunks, Mongo aux documents (BOOM
main) and ClickHouse (#4 layout).

    bench_ztf.py load-chunks NAME COPIES MAX_POINTS
    bench_ztf.py load-aux NAME [COPIES]
    bench_ztf.py read KIND NAME VARIANT [READERS]     KIND: chunks | aux | ch
    bench_ztf.py write KIND NAME WRITERS [ALERTS]

Reads take batches of 750 random objects. VARIANT is `all` (full history,
every column), `enrich` (full history, the columns enrichment uses) or
`window` (every column, the last 365 days).
"""

import json
import math
import os
import sys
import time
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from multiprocessing import Pool

import numpy as np
import pyarrow.parquet as pq
from bson import Binary
from pymongo import InsertOne, MongoClient, UpdateOne

from check import setup
from lcchunk import OPEN, Store, concat, rows, take
from ztf_data import DATA, DERIVED, TABLES, alerts

BATCH = 750
SERIES_KEY = {"prv_candidates": "prv_candidates", "prv_nondetections": "prv_nondetections", "fp_hists": "fp_hists"}
ALERT_COLS = ["jd", "magpsf", "sigmapsf", "diffmaglim", "psfFlux", "psfFluxErr", "band", "ra", "dec", "snr_psf", "programid"]
FORCED_COLS = ["jd", "magpsf", "sigmapsf", "diffmaglim", "forcediffimflux", "forcediffimfluxunc", "band",
               "magzpsci", "snr_psf", "programid", "procstatus"]
# Stored columns the chunk reader needs for those, the rest being derived.
ALERT_STORED = ["jd", "magpsf", "sigmapsf", "diffmaglim", "magzpsci", "isdiffpos", "fid", "ra", "dec", "programid"]
FORCED_STORED = ["jd", "diffmaglim", "forcediffimflux", "forcediffimfluxunc", "magzpsci", "fid", "programid", "procstatus"]
BANDS = np.array(["", "g", "r", "i"], dtype=object)


def db():
    return MongoClient(os.environ["MONGO_URI"])["lcchunk"]


def codec():
    return setup()[2]


def now_jd(objs):
    return max(v["jd"][0][-1] for o in objs.values() for v in o.values())


# -- loading -----------------------------------------------------------------


def load_chunks(name, copies, max_points):
    """Each object's whole history in one append (so older points close into
    chunks of max_points), then the same documents under `copies` prefixes."""
    _, objs, c = setup()
    d = db()
    coll = Store.create(d, "stage")
    store = Store(coll, c, max_points=max_points)
    keys = list(objs)
    t = time.time()
    for i in range(0, len(keys), 500):
        store.append({k: objs[k] for k in keys[i:i + 500]})
    print(f"encoded {len(keys)} objects in {time.time()-t:.0f} s")
    docs = list(coll.find())
    out = Store.create(d, name)
    for k in range(copies):
        p = f"{k:02d}" if copies > 1 else ""
        batch = []
        for doc in docs:
            doc = dict(doc)
            doc["_id"] = {"o": p + doc["_id"]["o"], "t": doc["_id"]["t"]}
            batch.append(doc)
        out.insert_many(batch, ordered=False)
    d.drop_collection("stage")
    report_size(name)


def aux_docs(prefix=""):
    per = {}
    for t in TABLES:
        for row in pq.read_table(f"{DATA}/{t}.parquet").to_pylist():
            oid = prefix + row.pop("objectId")
            point = {k: v for k, v in row.items() if v is not None and not (isinstance(v, float) and math.isnan(v))}
            per.setdefault(oid, {s: [] for s in TABLES})[t].append(point)
    return [{"_id": o, "version": 0, **a} for o, a in per.items()]


def load_aux(name, copies=1):
    """The sample as aux documents, under `copies` prefixes as load_chunks names them."""
    d = db()
    d.drop_collection(name)
    docs = aux_docs()
    for k in range(copies):
        p = f"{k:02d}" if copies > 1 else ""
        for i in range(0, len(docs), 1000):
            d[name].insert_many([{**doc, "_id": p + doc["_id"]} for doc in docs[i:i + 1000]], ordered=False)
    report_size(name)


def report_size(name):
    db().client.admin.command("fsync")  # storageSize counts only checkpointed blocks
    s = db().command("collStats", name)
    print(json.dumps({"collection": name, "count": s["count"], "storage_bytes": s["storageSize"],
                      "index_bytes": s["totalIndexSize"], "data_bytes": s["size"]}))


# -- reads -------------------------------------------------------------------


def derive(name, cols):
    """The derived fields enrichment reads, computed as ClickHouse's aliases are."""
    if name == "fp_hists":
        f, e, zp = cols["forcediffimflux"][0], cols["forcediffimfluxunc"][0], cols["magzpsci"][0]
        with np.errstate(all="ignore"):
            cols["magpsf"] = (zp - 2.5 * np.log10(np.abs(f)), None)
            cols["sigmapsf"] = (1.0857 * e / np.abs(f), None)
            cols["snr_psf"] = (f / e, None)
    else:
        m, s, zp = cols["magpsf"][0], cols["sigmapsf"][0], cols["magzpsci"][0]
        sign = np.where(cols["isdiffpos"][0], 1.0, -1.0)
        flux = sign * 10 ** (-0.4 * (m - 23.9)) * 1e9
        cols["psfFlux"] = (flux, None)
        cols["psfFluxErr"] = (s * np.abs(flux) / 1.0857, None)
        cols["snr_psf"] = (1.0857 / s, None)
    cols["band"] = (BANDS[cols["fid"][0]], None)
    return cols


class Readers:
    def __init__(self, kind, name, variant, since):
        self.kind, self.name, self.variant, self.since = kind, name, variant, since
        if kind == "chunks":
            self.store = Store(db()[name], codec())
        elif kind == "aux":
            self.coll = db()[name]
        else:
            self.pool = ThreadPoolExecutor(3)
            self.head = {"X-ClickHouse-User": os.environ["CH_USER"], "X-ClickHouse-Key": os.environ["CH_PASS"]}

    def read(self, oids):
        """(points read, seconds spent in the database call)."""
        v, since = self.variant, self.since
        if self.kind == "chunks":
            before = self.store.db_seconds
            want = None
            if v == "enrich":
                want = {"prv_candidates": ALERT_STORED, "prv_nondetections": ALERT_STORED, "fp_hists": FORCED_STORED}
            out = self.store.read(oids, want, since if v == "window" else None)
            if v == "enrich":
                for o in out.values():
                    for n, cols in o.items():
                        derive(n, cols)
            return sum(rows(c) for o in out.values() for c in o.values()), self.store.db_seconds - before
        if self.kind == "aux":
            if v == "all":
                proj = {s: 1 for s in TABLES}
            elif v == "enrich":
                proj = {f"{s}.{c}": 1 for s in TABLES for c in (FORCED_COLS if s == "fp_hists" else ALERT_COLS)}
            else:
                proj = {s: {"$filter": {"input": f"${s}", "cond": {"$gte": ["$$this.jd", since]}}} for s in TABLES}
            t = time.perf_counter()
            docs = list(self.coll.find({"_id": {"$in": oids}}, proj))
            return sum(len(d.get(s, [])) for d in docs for s in TABLES), time.perf_counter() - t
        tables = ["ztf_prv_candidates", "ztf_prv_nondetections", "ztf_fp_hists"]
        t = time.perf_counter()
        bodies = list(self.pool.map(lambda t: self.ch(t, oids), tables))
        return sum(b.count(b"\n") for b in bodies), time.perf_counter() - t

    def ch(self, table, oids):
        forced = table == "ztf_fp_hists"
        cols = "*"
        if self.variant == "enrich":
            cols = ", ".join(f"`{c}`" for c in ["objectId"] + (FORCED_COLS if forced else ALERT_COLS))
        min_jd = self.since if self.variant == "window" else 0.0
        sql = (f"SELECT {cols} FROM {self.name}.{table} WHERE objectId IN {{oids:Array(String)}} "
               f"AND jd >= {{min_jd:Float64}} ORDER BY objectId, jd, _version DESC LIMIT 1 BY objectId, jd "
               f"FORMAT JSONEachRow")
        q = {"query": sql, "param_oids": "[" + ",".join(f"'{o}'" for o in oids) + "]",
             "param_min_jd": repr(float(min_jd)), "output_format_json_quote_64bit_integers": "0",
             "asterisk_include_alias_columns": "1"}
        req = urllib.request.Request("http://127.0.0.1:8123/?" + urllib.parse.urlencode(q), data=b"", headers=self.head)
        with urllib.request.urlopen(req) as r:
            return r.read()


def object_ids(kind, name):
    """Every object, or those IDS_SQL selects from ClickHouse (the same set for every store)."""
    sql = os.environ.get("IDS_SQL")
    if kind == "ch" or sql:
        sql = sql or f"SELECT DISTINCT objectId FROM {name}.ztf_prv_nondetections"
        q = urllib.parse.urlencode({"query": sql + " FORMAT TSV"})
        head = {"X-ClickHouse-User": os.environ["CH_USER"], "X-ClickHouse-Key": os.environ["CH_PASS"]}
        with urllib.request.urlopen(urllib.request.Request("http://127.0.0.1:8123/?" + q, data=b"", headers=head)) as r:
            return r.read().decode().split()
    if kind == "chunks":
        return [d["_id"]["o"] for d in db()[name].find({"_id.t": OPEN}, {"_id": 1})]
    return [d["_id"] for d in db()[name].find({}, {"_id": 1})]


def _reader(args):
    kind, name, variant, since, batches, seed = args
    r = Readers(kind, name, variant, since)
    rng = np.random.default_rng(seed)
    times, spent, points = [], [], 0
    for b in batches:
        t = time.perf_counter()
        n, d = r.read(b)
        times.append(time.perf_counter() - t)
        spent.append(d)
        points += n
    return times, points, spent


def bench_read(kind, name, variant, readers=1, n_batches=8):
    _, objs, _ = setup()
    since = now_jd(objs) - 365
    ids = object_ids(kind, name)
    rng = np.random.default_rng(7)
    batches = [[ids[i] for i in rng.choice(len(ids), BATCH, replace=False)] for _ in range(n_batches * readers + 1)]
    _reader((kind, name, variant, since, batches[:1], 0))  # warm up
    with Pool(readers) as p:
        res = p.map(_reader, [(kind, name, variant, since, batches[1 + i * n_batches:1 + (i + 1) * n_batches], i)
                               for i in range(readers)])
    times = [x for r in res for x in r[0]]
    db_times = [x for r in res for x in r[2]]
    print(json.dumps({"read": kind, "name": name, "variant": variant, "readers": readers,
                      "objects": len(ids), "median_ms": round(1000 * float(np.median(times)), 1),
                      "db_median_ms": round(1000 * float(np.median(db_times)), 1),
                      "p90_ms": round(1000 * float(np.percentile(times, 90)), 1),
                      # per reader busy time, leaving out process start-up
                      "batches_per_s": round(len(times) / max(sum(r[0]) for r in res), 2),
                      "points_per_batch": round(sum(r[1] for r in res) / len(times))}))


# -- writes ------------------------------------------------------------------


def to_docs(cols):
    names = list(cols)
    n = rows(cols)
    out = [{} for _ in range(n)]
    for k in names:
        vals, ok = cols[k]
        vals = vals.tolist() if hasattr(vals, "tolist") else list(vals)
        for i in range(n):
            if ok is None or ok[i]:
                v = vals[i]
                if not (isinstance(v, float) and math.isnan(v)):
                    out[i][k] = v
    return out


def _writer(args):
    kind, name, replay = args
    times, spent = [], []
    if kind == "chunks":
        store = Store(db()[name], codec())
    elif kind == "aux":
        coll = db()[name]
    else:
        head = {"X-ClickHouse-User": os.environ["CH_USER"], "X-ClickHouse-Key": os.environ["CH_PASS"]}
    for i in range(0, len(replay), 100):
        batch = {}
        for _, oid, payload in replay[i:i + 100]:
            mine = batch.setdefault(oid, {})
            for k, v in payload.items():
                mine[k] = v if k not in mine else concat([mine[k], v])
        t = time.perf_counter()
        if kind == "chunks":
            before = store.db_seconds
            store.append(batch)
            d = store.db_seconds - before
        elif kind == "aux":
            d = write_aux(coll, batch)
        else:
            d = write_ch(head, name, batch)
        times.append(time.perf_counter() - t)
        spent.append(d)
    return times, spent


def write_aux(coll, batch):
    """BOOM main: read the stored jds and version, push only the new points.
    Returns the seconds spent in MongoDB."""
    proj = {f"{s}.jd": 1 for s in TABLES}
    proj["version"] = 1
    t = time.perf_counter()
    have = {d["_id"]: d for d in coll.find({"_id": {"$in": list(batch)}}, proj)}
    spent = time.perf_counter() - t
    ops = []
    for oid, ser in batch.items():
        doc = have.get(oid)
        push = {}
        for s, cols in ser.items():
            jd = cols["jd"][0]
            known = np.array([p["jd"] for p in doc.get(s, [])]) if doc else np.array([])
            _, first = np.unique(jd, return_index=True)
            new = take(cols, first[~np.isin(jd[first], known)])
            if rows(new):
                push[s] = {"$each": to_docs(new)}
        if not push:
            continue
        if doc:
            ops.append(UpdateOne({"_id": oid, "version": doc.get("version", 0)}, {"$push": push, "$inc": {"version": 1}}))
        else:
            ops.append(InsertOne({"_id": oid, "version": 0, **{s: p["$each"] for s, p in push.items()}}))
    if ops:
        t = time.perf_counter()
        coll.bulk_write(ops, ordered=False)
        spent += time.perf_counter() - t
    return spent


def write_ch(head, name, batch):
    """#3: one plain insert per table of every row the alerts carry, repeats
    included; reads drop them. Returns the seconds spent in ClickHouse."""
    per = {s: [] for s in TABLES}
    for oid, ser in batch.items():
        for s, cols in ser.items():
            cols = {k: v for k, v in cols.items() if k not in DERIVED[s]}
            for d in to_docs(cols):
                d["objectId"] = oid
                per[s].append(d)
    spent = 0.0
    for s, docs in per.items():
        if not docs:
            continue
        body = "\n".join(json.dumps(d) for d in docs).encode()
        q = urllib.parse.urlencode({"query": f"INSERT INTO {name}.ztf_{s} FORMAT JSONEachRow",
                                    "input_format_skip_unknown_fields": "1"})
        t = time.perf_counter()
        urllib.request.urlopen(urllib.request.Request("http://127.0.0.1:8123/?" + q, data=body, headers=head)).read()
        spent += time.perf_counter() - t
    return spent


def ch_sql(sql):
    head = {"X-ClickHouse-User": os.environ["CH_USER"], "X-ClickHouse-Key": os.environ["CH_PASS"]}
    req = urllib.request.Request("http://127.0.0.1:8123/", data=sql.encode(), headers=head)
    with urllib.request.urlopen(req) as r:
        return r.read().decode()


def reset(kind, name):
    """An empty store to write into; ClickHouse copies the schema of CH_TEMPLATE (default m_g)."""
    if kind == "chunks":
        Store.create(db(), name)
    elif kind == "aux":
        db().drop_collection(name)
    else:
        ch_sql(f"CREATE DATABASE IF NOT EXISTS {name}")
        for s in TABLES:
            ch_sql(f"DROP TABLE IF EXISTS {name}.ztf_{s} SYNC")
            ch_sql(f"CREATE TABLE {name}.ztf_{s} AS {os.environ.get('CH_TEMPLATE', 'm_g')}.ztf_{s}")


def bench_write(kind, name, writers, n_alerts=None):
    _, objs, _ = setup()
    replay = alerts(objs)
    if n_alerts:
        replay = replay[:n_alerts]
    parts = [[a for a in replay if hash(a[1]) % writers == w] for w in range(writers)]
    reset(kind, name)
    with Pool(writers) as p:
        res = p.map(_writer, [(kind, name, part) for part in parts])
    times = [x for r in res for x in r[0]]
    db_times = [x for r in res for x in r[1]]
    print(json.dumps({"write": kind, "name": name, "writers": writers, "alerts": len(replay),
                      "alerts_per_s": round(len(replay) / max(sum(r[0]) for r in res)), "batch_median_ms": round(1000 * float(np.median(times)), 1),
                      "db_median_ms": round(1000 * float(np.median(db_times)), 1),
                      "db_p90_ms": round(1000 * float(np.percentile(db_times, 90)), 1),
                      "batch_p90_ms": round(1000 * float(np.percentile(times, 90)), 1)}))


if __name__ == "__main__":
    cmd, *a = sys.argv[1:]
    if cmd == "load-chunks":
        load_chunks(a[0], int(a[1]), int(a[2]))
    elif cmd == "load-aux":
        load_aux(a[0], int(a[1]) if len(a) > 1 else 1)
    elif cmd == "size":
        report_size(a[0])
    elif cmd == "read":
        bench_read(a[0], a[1], a[2], int(a[3]) if len(a) > 3 else 1)
    elif cmd == "write":
        bench_write(a[0], a[1], int(a[2]), int(a[3]) if len(a) > 3 else None)
