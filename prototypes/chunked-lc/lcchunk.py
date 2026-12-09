"""Chunked light curves: each object's points in a few compressed, column-encoded
chunks stored in MongoDB.

An object has one open chunk, which takes every new point, and any number of
closed chunks, which are compressed once and never rewritten. The open chunk's
`_id` is `{o: objectId, t: inf}`, so a writer finds it by key; it also lists the
closed chunks, so a reader fetches an object with two `_id $in` lookups however
long its history is.

Inside a chunk, each series (e.g. prv_candidates) is a block of columns. Columns
of the same width and codec are encoded together: `delta` stores the difference
of each value's bits from the previous one (zigzag), `raw` the bits as they are,
and both are byte-transposed so zstd sees the slowly changing high bytes
together. Nulls are a bitmap; their slots repeat the previous value.
"""

import struct
import time
from dataclasses import dataclass, field

import numpy as np
import zstandard as zstd
from bson import Binary
from pymongo import InsertOne, UpdateOne
from pymongo.errors import BulkWriteError

OPEN = float("inf")

# Column kinds: numpy dtype, and the unsigned type its bits are encoded as.
KINDS = {
    "f8": (np.float64, np.uint64),
    "f4": (np.float32, np.uint32),
    "i8": (np.int64, np.uint64),
    "i4": (np.int32, np.uint32),
    "i2": (np.int16, np.uint16),
    "u1": (np.uint8, np.uint8),
    "bool": (np.bool_, None),
    "str": (object, None),
}


@dataclass
class Series:
    """A series' columns, in order: (name, kind, codec). `jd` must be one of them."""

    name: str
    columns: list
    groups: list = field(init=False)

    def __post_init__(self):
        # Fixed-width columns grouped by (kind, codec), in first-seen order.
        groups = {}
        for i, (name, kind, codec) in enumerate(self.columns):
            if kind not in ("bool", "str"):
                groups.setdefault((kind, codec), []).append(i)
        bools = [i for i, c in enumerate(self.columns) if c[1] == "bool"]
        self.groups = [(k, c, ix) for (k, c), ix in groups.items()]
        if bools:
            self.groups.append(("bool", None, bools))
        self.strs = [i for i, c in enumerate(self.columns) if c[1] == "str"]
        self.index = {c[0]: i for i, c in enumerate(self.columns)}


class Codec:
    """Encodes and decodes chunk payloads for a fixed set of series."""

    def __init__(self, series, dictionary=None):
        self.series = series  # list of Series; position is the series id
        self.by_name = {s.name: i for i, s in enumerate(series)}
        self.dictionary = dictionary
        d = zstd.ZstdCompressionDict(dictionary) if dictionary else None
        self.fast = zstd.ZstdCompressor(level=3, dict_data=d)
        self.small = zstd.ZstdCompressor(level=19, dict_data=d)
        self.dctx = zstd.ZstdDecompressor(dict_data=d)

    # -- encoding -----------------------------------------------------------

    def encode_series(self, s, cols):
        """cols: name -> (values, valid or None), all of one length."""
        n = len(cols["jd"][0])
        out = [struct.pack("<I", n)]
        valid = [cols[c[0]][1] for c in s.columns]
        nullable = np.array([v is not None and not v.all() for v in valid])
        out.append(np.packbits(nullable).tobytes())
        if nullable.any():
            mask = np.stack([valid[i] for i in np.flatnonzero(nullable)])
            out.append(np.packbits(mask, axis=1).tobytes())
        for kind, codec, ix in s.groups:
            if kind == "bool":
                a = np.stack([_fill(cols[s.columns[i][0]], codec) for i in ix])
                buf = np.packbits(a.astype(bool), axis=1).tobytes()
            else:
                dt, ut = KINDS[kind]
                a = np.stack([_fill(cols[s.columns[i][0]], codec).astype(dt, copy=False) for i in ix]).view(ut)
                if codec == "delta" and n:
                    d = a.copy()
                    d[:, 1:] = a[:, 1:] - a[:, :-1]
                    a = (d << ut(1)) ^ (d.view(_signed(ut)) >> (8 * a.itemsize - 1)).view(ut)
                w = a.itemsize
                buf = a.view(np.uint8).reshape(len(ix), n, w).transpose(0, 2, 1).tobytes()
            out.append(struct.pack("<I", len(buf)))
            out.append(buf)
        for i in s.strs:
            vals, ok = cols[s.columns[i][0]]
            vals = np.asarray(vals, dtype=object)
            if ok is not None:
                vals = np.where(ok, vals, "")
            uniq, codes = np.unique(vals.astype(str), return_inverse=True)
            joined = "\0".join(uniq).encode()
            ct = np.uint8 if len(uniq) <= 256 else np.uint16
            out.append(struct.pack("<HI", len(uniq), len(joined)))
            out.append(joined)
            out.append(codes.astype(ct).tobytes())
        return b"".join(out)

    def encode(self, chunk, level="fast"):
        """chunk: series name -> cols. Returns compressed bytes."""
        parts = [struct.pack("<B", len(chunk))]
        for name, cols in chunk.items():
            sid = self.by_name[name]
            body = self.encode_series(self.series[sid], cols)
            parts.append(struct.pack("<BI", sid, len(body)))
            parts.append(body)
        raw = b"".join(parts)
        return (self.fast if level == "fast" else self.small).compress(raw), len(raw)

    # -- decoding -----------------------------------------------------------

    def decode_series(self, s, buf, want=None):
        """Returns name -> (values, valid or None) for the columns in `want` (all if None)."""
        (n,) = struct.unpack_from("<I", buf, 0)
        p = 4
        k = len(s.columns)
        nb = (k + 7) // 8
        nullable = np.unpackbits(np.frombuffer(buf, np.uint8, nb, p))[:k].astype(bool)
        p += nb
        valid = {}
        if nullable.any():
            rows = int(nullable.sum())
            rb = (n + 7) // 8
            m = np.unpackbits(np.frombuffer(buf, np.uint8, rows * rb, p).reshape(rows, rb), axis=1, count=n).astype(bool)
            p += rows * rb
            for j, i in enumerate(np.flatnonzero(nullable)):
                valid[i] = m[j]
        wanted = None if want is None else {s.index[c] for c in want if c in s.index}
        out = {}
        for kind, codec, ix in s.groups:
            (ln,) = struct.unpack_from("<I", buf, p)
            p += 4
            if wanted is not None and not wanted.intersection(ix):
                p += ln
                continue
            if kind == "bool":
                a = np.unpackbits(np.frombuffer(buf, np.uint8, ln, p).reshape(len(ix), -1), axis=1, count=n).astype(bool)
            else:
                dt, ut = KINDS[kind]
                w = np.dtype(ut).itemsize
                a = np.frombuffer(buf, np.uint8, ln, p).reshape(len(ix), w, n).transpose(0, 2, 1).copy().view(ut).reshape(len(ix), n)
                if codec == "delta":
                    a = (a >> ut(1)) ^ (ut(0) - (a & ut(1)))
                    a = np.cumsum(a, axis=1, dtype=ut)
                a = a.view(dt)
            p += ln
            for j, i in enumerate(ix):
                if wanted is None or i in wanted:
                    out[s.columns[i][0]] = (a[j], valid.get(i))
        for i in s.strs:
            nu, lj = struct.unpack_from("<HI", buf, p)
            p += 6
            uniq = np.array(bytes(buf[p:p + lj]).decode().split("\0"), dtype=object)
            p += lj
            ct = np.uint8 if nu <= 256 else np.uint16
            codes = np.frombuffer(buf, ct, n, p)
            p += n * np.dtype(ct).itemsize
            if wanted is None or i in wanted:
                out[s.columns[i][0]] = (uniq[codes], valid.get(i))
        return out

    def decode(self, blob, want=None):
        """want: series name -> column names (None for every series and column)."""
        buf = memoryview(self.dctx.decompress(bytes(blob)))
        (ns,) = struct.unpack_from("<B", buf, 0)
        p = 1
        out = {}
        for _ in range(ns):
            sid, ln = struct.unpack_from("<BI", buf, p)
            p += 5
            s = self.series[sid]
            if want is None or s.name in want:
                cols = None if want is None else want[s.name]
                out[s.name] = self.decode_series(s, buf[p:p + ln], cols)
            p += ln
        return out


def _signed(ut):
    return {np.uint64: np.int64, np.uint32: np.int32, np.uint16: np.int16, np.uint8: np.int8}[ut]


def _fill(col, codec):
    """Values with null slots holding the previous value (delta) or zero (raw)."""
    vals, ok = col
    vals = np.asarray(vals)
    if ok is None or ok.all():
        return vals
    vals = vals.copy()
    if codec == "delta":
        idx = np.where(ok, np.arange(len(ok)), 0)
        np.maximum.accumulate(idx, out=idx)
        vals = vals[idx]
        if not ok[0]:
            vals[: np.argmax(ok) if ok.any() else len(ok)] = 0
    else:
        vals[~ok] = 0
    return vals


# -- column tables -----------------------------------------------------------


def take(cols, sel):
    return {k: (v[sel], None if ok is None else ok[sel]) for k, (v, ok) in cols.items()}


def concat(parts):
    parts = [p for p in parts if p and len(p["jd"][0])]
    if not parts:
        return None
    if len(parts) == 1:
        return parts[0]
    out = {}
    for k in parts[0]:
        vals = np.concatenate([p[k][0] for p in parts])
        oks = [p[k][1] for p in parts]
        ok = None if all(o is None for o in oks) else np.concatenate(
            [np.ones(len(p[k][0]), bool) if o is None else o for p, o in zip(parts, oks)])
        out[k] = (vals, ok)
    return out


def rows(cols):
    return 0 if cols is None else len(cols["jd"][0])


# -- store -------------------------------------------------------------------


class Store:
    """Chunked light curves in one MongoDB collection.

    max_points: an open chunk with more points than this closes its points older
    than `repeat_window` days before its newest one. Alerts resend at most that
    much history, so anything older reaching the writer is a repeat and dropped.
    """

    def __init__(self, coll, codec, max_points=4096, repeat_window=30.0):
        self.coll = coll
        self.codec = codec
        self.max_points = max_points
        self.repeat_window = repeat_window
        self.db_seconds = 0.0  # time spent in MongoDB calls, for benchmarks

    @staticmethod
    def create(db, name):
        # An ordinary _id index: a clustered collection answers `_id $in` with one
        # scan from the smallest key to the largest, i.e. most of the collection.
        db.drop_collection(name)
        db.create_collection(name)
        return db[name]

    def append(self, batch):
        """batch: objectId -> series -> cols, the points of one alert batch.

        Returns (open chunks rewritten, chunks closed, version conflicts)."""
        ids = [{"o": o, "t": OPEN} for o in batch]
        t = time.perf_counter()
        current = {d["_id"]["o"]: d for d in self.coll.find({"_id": {"$in": ids}})}
        self.db_seconds += time.perf_counter() - t
        ops = []
        closed = 0
        for oid, new in batch.items():
            doc = current.get(oid)
            have = self.codec.decode(doc["b"]) if doc else {}
            floor = doc["l"] if doc else -np.inf
            merged = {}
            changed = False
            for name in set(have) | set(new):
                old = have.get(name)
                add = new.get(name)
                if add is not None and rows(add):
                    add = take(add, add["jd"][0] >= floor)
                if not rows(add):
                    if old is not None:
                        merged[name] = old
                    continue
                if old is not None and rows(old):
                    known = np.isin(add["jd"][0], old["jd"][0])
                    add = take(add, ~known)
                if not rows(add):
                    merged[name] = old
                    continue
                changed = True
                both = concat([old, add])
                # Sorted by jd; the first occurrence, so the stored copy wins.
                _, first = np.unique(both["jd"][0], return_index=True)
                merged[name] = take(both, first)
            if not changed:
                continue
            c = list(doc["c"]) if doc else []
            total = sum(rows(v) for v in merged.values())
            if total > self.max_points:
                newest = max(v["jd"][0][-1] for v in merged.values())
                cut = newest - self.repeat_window
                old_part = {k: take(v, v["jd"][0] < cut) for k, v in merged.items()}
                old_part = {k: v for k, v in old_part.items() if rows(v)}
                n_old = sum(rows(v) for v in old_part.values())
                if n_old >= self.max_points // 2:
                    # Pieces of at most max_points, split at jd over every series.
                    jd = np.sort(np.concatenate([v["jd"][0] for v in old_part.values()]))
                    k = -(-n_old // self.max_points)
                    edges = [jd[(i * n_old) // k] for i in range(1, k)]
                    for lo, hi in zip([-np.inf] + edges, edges + [np.inf]):
                        piece = {n: take(v, (v["jd"][0] >= lo) & (v["jd"][0] < hi)) for n, v in old_part.items()}
                        piece = {n: v for n, v in piece.items() if rows(v)}
                        if not piece:
                            continue
                        t0 = min(v["jd"][0][0] for v in piece.values())
                        t1 = max(v["jd"][0][-1] for v in piece.values())
                        blob, _ = self.codec.encode(piece, level="small")
                        ops.append(InsertOne({"_id": {"o": oid, "t": float(t0)}, "e": float(t1),
                                              "n": sum(rows(v) for v in piece.values()), "b": Binary(blob)}))
                        c.append([float(t0), float(t1)])
                        closed += 1
                    merged = {n: take(v, v["jd"][0] >= cut) for n, v in merged.items()}
                    merged = {n: v for n, v in merged.items() if rows(v)}
                    floor = cut
            blob, _ = self.codec.encode(merged, level="fast")
            body = {"b": Binary(blob), "l": float(floor), "c": c, "n": sum(rows(v) for v in merged.values())}
            if doc:
                ops.append(UpdateOne({"_id": doc["_id"], "v": doc["v"]}, {"$set": body, "$inc": {"v": 1}}))
            else:
                ops.append(InsertOne({"_id": {"o": oid, "t": OPEN}, "v": 0, **body}))
        conflicts = 0
        if ops:
            t = time.perf_counter()
            res = self.coll.bulk_write(ops, ordered=False)
            self.db_seconds += time.perf_counter() - t
            conflicts = sum(1 for op in ops if isinstance(op, UpdateOne)) - res.matched_count
        return len(ops) - closed, closed, conflicts

    def read(self, oids, want=None, since=None):
        """objectId -> series -> cols, oldest first; `since` keeps jd >= since."""
        t = time.perf_counter()
        opens = list(self.coll.find({"_id": {"$in": [{"o": o, "t": OPEN} for o in oids]}}))
        need = [{"o": d["_id"]["o"], "t": t0} for d in opens for t0, t1 in d["c"] if since is None or t1 >= since]
        closed = {}
        if need:
            for d in self.coll.find({"_id": {"$in": need}}):
                closed.setdefault(d["_id"]["o"], []).append(d)
        self.db_seconds += time.perf_counter() - t
        out = {}
        for d in opens:
            oid = d["_id"]["o"]
            docs = sorted(closed.get(oid, []), key=lambda x: x["_id"]["t"]) + [d]
            parts = [self.codec.decode(x["b"], want) for x in docs]
            names = {n for p in parts for n in p}
            res = {}
            for name in names:
                cols = concat([p.get(name) for p in parts])
                if cols is not None and since is not None:
                    cols = take(cols, cols["jd"][0] >= since)
                if cols is not None:
                    res[name] = cols
            out[oid] = res
        return out


# -- append buffer -----------------------------------------------------------


class RowPacker:
    """One series' points as fixed-width binary rows, for the append buffer.

    Strings take `str_width` bytes of UTF-8; nulls are a validity bitmap per row."""

    def __init__(self, s, str_width=16):
        self.series = s
        self.width = str_width
        fields = [(name, f"S{str_width}" if kind == "str" else np.dtype(KINDS[kind][0]).newbyteorder("<"))
                  for name, kind, _ in s.columns]
        fields.append(("_valid", np.uint8, ((len(s.columns) + 7) // 8,)))
        self.dtype = np.dtype(fields)

    def pack(self, cols):
        """One bytes object per row."""
        n = rows(cols)
        a = np.zeros(n, self.dtype)
        masks = []
        for name, kind, _ in self.series.columns:
            vals, ok = cols[name]
            ok = np.ones(n, bool) if ok is None else ok
            if kind == "str":
                enc = np.char.encode(np.where(ok, np.asarray(vals, dtype=object), "").astype(str), "utf-8")
                if n and enc.dtype.itemsize > self.width:
                    raise ValueError(f"{name}: a value is longer than {self.width} bytes")
                a[name] = enc
            else:
                a[name] = _fill((vals, ok), "raw")
            masks.append(ok)
        a["_valid"] = np.packbits(np.stack(masks), axis=0).T
        b, w = a.tobytes(), self.dtype.itemsize
        return [b[i * w:(i + 1) * w] for i in range(n)]

    def unpack(self, blobs):
        a = np.frombuffer(b"".join(blobs), self.dtype)
        valid = np.unpackbits(a["_valid"], axis=1, count=len(self.series.columns)).astype(bool)
        out = {}
        for j, (name, kind, _) in enumerate(self.series.columns):
            ok = valid[:, j]
            vals = np.char.decode(a[name], "utf-8").astype(object) if kind == "str" else a[name].astype(KINDS[kind][0])
            out[name] = (vals, None if ok.all() else ok.copy())
        return out


def _merge(first, then):
    """Both tables' points sorted by jd; where a jd repeats, `first`'s copy wins."""
    both = concat([first, then])
    if both is None:
        return None
    _, keep = np.unique(both["jd"][0], return_index=True)
    return take(both, keep)


class BufferedStore:
    """Chunks plus an insert-only buffer of single points in `{name}_buf`.

    An append inserts one small document per point, keyed (object, series, jd);
    the unique key keeps the first copy of a repeat. `compact` moves buffered
    points into the chunks through Store.append, which drops points the chunks
    already hold, then deletes them from the buffer, so each compaction rewrites
    an object's open chunk once. Reads merge chunks and buffer, the chunks' copy
    first. Compaction expects one job at a time.
    """

    def __init__(self, store, buf):
        self.store = store
        self.buf = buf
        self.packers = [RowPacker(s) for s in store.codec.series]
        self.db_seconds = 0.0  # buffer calls only; the chunks' are store.db_seconds

    @staticmethod
    def create(db, name):
        """New chunk and buffer collections."""
        return Store.create(db, name), BufferedStore.create_buffer(db, name)

    @staticmethod
    def create_buffer(db, name):
        db.drop_collection(name + "_buf")
        db[name + "_buf"].create_index([("o", 1), ("s", 1), ("t", 1)], unique=True)
        return db[name + "_buf"]

    def append(self, batch):
        """batch: objectId -> series -> cols. Returns how many points were repeats."""
        docs = []
        for oid, ser in batch.items():
            for name, cols in ser.items():
                sid = self.store.codec.by_name[name]
                for t, r in zip(cols["jd"][0].tolist(), self.packers[sid].pack(cols)):
                    docs.append({"o": oid, "s": sid, "t": t, "r": Binary(r)})
        if not docs:
            return 0
        t = time.perf_counter()
        try:
            self.buf.insert_many(docs, ordered=False)
            repeats = 0
        except BulkWriteError as e:
            errors = e.details["writeErrors"]
            if any(x["code"] != 11000 for x in errors):
                raise
            repeats = len(errors)
        self.db_seconds += time.perf_counter() - t
        return repeats

    def _tables(self, docs):
        groups = {}
        for d in docs:
            groups.setdefault((d["o"], d["s"]), []).append(d["r"])
        out = {}
        for (oid, sid), blobs in groups.items():
            out.setdefault(oid, {})[self.store.codec.series[sid].name] = self.packers[sid].unpack(blobs)
        return out

    def read(self, oids, want=None, since=None):
        """As Store.read; `want` must include jd."""
        out = self.store.read(oids, want, since)
        q = {"o": {"$in": list(oids)}}
        if since is not None:
            q["t"] = {"$gte": since}
        t = time.perf_counter()
        docs = list(self.buf.find(q, {"_id": 0, "o": 1, "s": 1, "r": 1}))
        self.db_seconds += time.perf_counter() - t
        for oid, ser in self._tables(docs).items():
            res = out.setdefault(oid, {})
            for name, cols in ser.items():
                if want is not None:
                    if name not in want:
                        continue
                    cols = {k: v for k, v in cols.items() if k in want[name]}
                res[name] = _merge(res.get(name), cols)
        return out

    def compact(self, before=None, batch_size=500):
        """Moves buffered points with jd < before (all if None) into the chunks.

        Returns (points moved, open chunks rewritten, chunks closed). A batch whose
        chunk write meets a version conflict stays buffered for the next run."""
        q = {} if before is None else {"t": {"$lt": before}}
        t = time.perf_counter()
        oids = self.buf.distinct("o", q)
        self.db_seconds += time.perf_counter() - t
        moved = rewritten = closed = 0
        for i in range(0, len(oids), batch_size):
            part = {**q, "o": {"$in": oids[i:i + batch_size]}}
            t = time.perf_counter()
            docs = list(self.buf.find(part, {"o": 1, "s": 1, "r": 1}))
            self.db_seconds += time.perf_counter() - t
            w, c, conflicts = self.store.append(self._tables(docs))
            if conflicts:
                continue
            t = time.perf_counter()
            self.buf.delete_many({"_id": {"$in": [d["_id"] for d in docs]}})
            self.db_seconds += time.perf_counter() - t
            moved, rewritten, closed = moved + len(docs), rewritten + w, closed + c
        return moved, rewritten, closed
