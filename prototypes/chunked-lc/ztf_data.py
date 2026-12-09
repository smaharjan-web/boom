"""The 20k-object ZTF production sample as per-object column tables, the codec
trained on it, and an alert-by-alert replay of it."""

import os
import pickle

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import zstandard as zstd

from lcchunk import KINDS, Codec, Series, take

DATA = os.environ.get("ZTF_SAMPLE", "sample")
TABLES = ["prv_candidates", "prv_nondetections", "fp_hists"]
# Fields BOOM computes from stored ones on read (as ClickHouse does with ALIAS columns).
DERIVED = {
    "prv_candidates": ["psfFlux", "psfFluxErr", "snr_psf", "apFlux", "apFluxErr", "snr_ap", "band"],
    "prv_nondetections": ["psfFlux", "psfFluxErr", "snr_psf", "apFlux", "apFluxErr", "snr_ap", "band"],
    "fp_hists": ["magpsf", "sigmapsf", "psfFlux", "psfFluxErr", "isdiffpos", "snr_psf", "band"],
}
ARROW_KIND = {pa.float64(): "f8", pa.float32(): "f4", pa.int64(): "i8", pa.int32(): "i4",
              pa.int16(): "i2", pa.bool_(): "bool", pa.string(): "str", pa.large_string(): "str"}


def load_tables(copies=1):
    """series -> (objectIds sorted, cols, starts, ends), cols holding every row.

    copies > 1 repeats the sample with prefixed objectIds, as the ClickHouse
    benchmark tables do."""
    out = {}
    for t in TABLES:
        tb = pq.read_table(f"{DATA}/{t}.parquet").drop(DERIVED[t])
        if copies > 1:
            parts = []
            for k in range(copies):
                oid = pa.compute.binary_join_element_wise(f"{k:02d}", tb.column("objectId"), "")
                parts.append(tb.set_column(0, "objectId", oid))
            tb = pa.concat_tables(parts)
        # Stable, so repeats of a jd keep their order in the aux arrays.
        tb = tb.take(pa.compute.sort_indices(tb, [("objectId", "ascending"), ("jd", "ascending")]))
        oids = tb.column("objectId").to_numpy(zero_copy_only=False)
        cols = {}
        for f in tb.schema:
            if f.name == "objectId":
                continue
            c = tb.column(f.name).combine_chunks()
            ok = c.is_valid().to_numpy(zero_copy_only=False)
            vals = c.to_numpy(zero_copy_only=False)
            if ARROW_KIND[f.type] in ("f8", "f4", "i8", "i4", "i2") and not ok.all():
                vals = c.fill_null(0).to_numpy(zero_copy_only=False)
            cols[f.name] = (vals, None if ok.all() else ok)
        starts = np.flatnonzero(np.r_[True, oids[1:] != oids[:-1]])
        ends = np.r_[starts[1:], len(oids)]
        out[t] = (oids[starts], cols, starts, ends, tb.schema)
    return out


def per_object(tables):
    """objectId -> series -> cols."""
    objs = {}
    for t, (oids, cols, starts, ends, _) in tables.items():
        for oid, s, e in zip(oids, starts, ends):
            objs.setdefault(oid, {})[t] = take(cols, slice(s, e))
    return objs


def choose_codecs(tables, sample_rows=400_000):
    """Series list with, per fixed-width column, whichever of raw or delta
    compresses smaller on the sample (delta taken within each object)."""
    cctx = zstd.ZstdCompressor(level=3)
    series = []
    for t in TABLES:
        oids, cols, starts, ends, schema = tables[t]
        n = min(sample_rows, ends[-1])
        first = np.zeros(n, bool)
        first[starts[starts < n]] = True
        spec = []
        for f in schema:
            if f.name == "objectId":
                continue
            kind = ARROW_KIND[f.type]
            codec = "raw"
            if kind not in ("bool", "str"):
                dt, ut = KINDS[kind]
                a = cols[f.name][0][:n].astype(dt).view(ut)
                d = a.copy()
                d[1:] = a[1:] - a[:-1]
                d[first] = a[first]
                w = a.itemsize
                raw = len(cctx.compress(a.view(np.uint8).reshape(n, w).T.tobytes()))
                dl = len(cctx.compress(d.view(np.uint8).reshape(n, w).T.tobytes()))
                codec = "delta" if dl < raw else "raw"
            spec.append((f.name, kind, codec))
        series.append(Series(t, spec))
    return series


def train_codec(series, objs, n=4000, size=110 * 1024, seed=0):
    """Codec with a zstd dictionary trained on n objects' uncompressed chunks."""
    plain = Codec(series)
    rng = np.random.default_rng(seed)
    keys = list(objs)
    samples = []
    for i in rng.choice(len(keys), min(n, len(keys)), replace=False):
        chunk = objs[keys[i]]
        parts = [bytes([len(chunk)])]
        for name, cols in chunk.items():
            sid = plain.by_name[name]
            body = plain.encode_series(series[sid], cols)
            parts.append(bytes([sid]) + len(body).to_bytes(4, "little") + body)
        samples.append(b"".join(parts))
    d = zstd.train_dictionary(size, samples, level=19)
    return Codec(series, d.as_bytes())


def alerts(objs, window=30.0):
    """Alert-by-alert replay, oldest first: (jd, objectId, series -> cols).

    Each detection is an alert carrying the last `window` days of every series
    and anything since the object's previous alert; its first alert carries all
    its earlier history and a last one anything after its last detection, so
    every row is sent at least once."""
    out = []
    for oid, ser in objs.items():
        det = ser.get("prv_candidates")
        if det is None or not len(det["jd"][0]):
            out.append((max(v["jd"][0][-1] for v in ser.values()), oid, ser))
            continue
        djd = np.unique(det["jd"][0])
        for i, t in enumerate(djd):
            lo = -np.inf if i == 0 else min(djd[i - 1], t - window)
            payload = {k: take(v, (v["jd"][0] > lo) & (v["jd"][0] <= t)) for k, v in ser.items()}
            out.append((t, oid, {k: v for k, v in payload.items() if len(v["jd"][0])}))
        tail = {k: take(v, v["jd"][0] > djd[-1]) for k, v in ser.items()}
        tail = {k: v for k, v in tail.items() if len(v["jd"][0])}
        if tail:
            out.append((max(v["jd"][0][-1] for v in tail.values()), oid, tail))
    out.sort(key=lambda a: a[0])
    return out


def cached(path, fn):
    if os.path.exists(path):
        with open(path, "rb") as f:
            return pickle.load(f)
    obj = fn()
    with open(path, "wb") as f:
        pickle.dump(obj, f, protocol=5)
    return obj
