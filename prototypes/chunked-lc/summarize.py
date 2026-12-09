"""Markdown tables from the JSON lines the benchmarks print (results.jsonl)."""

import json
import sys
from collections import defaultdict

STORES = {"chunks": "chunks", "aux": "aux", "ch": "ClickHouse", "ts": "time series"}


def table(head, rows):
    out = ["| " + " | ".join(head) + " |", "|" + "---|" * len(head)]
    out += ["| " + " | ".join(str(c) for c in r) + " |" for r in rows]
    return "\n".join(out)


def ms(r):
    """Total time, with the database's share in parentheses when it differs."""
    if r is None:
        return ""
    t, d = r["median_ms"], r.get("db_median_ms", r["median_ms"])
    return f"{t:g} ms" if abs(t - d) < 0.05 * t else f"{t:g} ms ({d:g})"


def main(path):
    res = [json.loads(line) for line in open(path)]
    reads = defaultdict(dict)
    for r in (r for r in res if "read" in r and "variant" in r):
        scale = "500k" if "500k" in r["name"] or r["name"].startswith("rb_") else "20k"
        reads[(scale, r["variant"], r["readers"])][r["read"]] = r
    for scale in ("20k", "500k"):
        rows = []
        for (s, v, n), by in sorted(reads.items()):
            if s != scale:
                continue
            rows.append([v, n] + [f"{ms(by.get(k))}, {by[k]['batches_per_s']}/s" if k in by else ""
                                  for k in ("chunks", "aux", "ch")])
        if rows:
            print(f"\nZTF reads, {scale} objects, 750 per batch: median (database share), batches per second\n")
            print(table(["read", "readers", "chunks", "aux", "ClickHouse"], rows))

    writes = [r for r in res if "write" in r]
    if writes:
        print("\nZTF writes, alert replay in 100-alert batches\n")
        print(table(["store", "writers", "alerts/s", "batch median", "database median", "database p90"],
                    [[STORES[r["write"]], r["writers"], r["alerts_per_s"], f"{r['batch_median_ms']:g} ms",
                      f"{r['db_median_ms']:g} ms", f"{r['db_p90_ms']:g} ms"] for r in writes]))

    sizes = [r for r in res if "collection" in r or "bytes_per_point" in r]
    if sizes:
        print("\nSizes\n")
        print(table(["store", "bytes", "per point"],
                    [[r.get("collection") or f"{r['kind']} {r['name']}",
                      f"{(r.get('storage_bytes', 0) + r.get('index_bytes', 0)) or r.get('bytes'):,}",
                      r.get("bytes_per_point", "")] for r in sizes]))

    argus = defaultdict(dict)
    for r in (r for r in res if "scenario" in r):
        argus[r["scenario"]][r["read"]] = r
    if argus:
        print("\nArgus reads: median (database share), points\n")
        print(table(["read"] + [STORES[k] for k in ("chunks", "ts", "ch")],
                    [[sc] + [f"{ms(by.get(k))}, {by[k]['points']:,}" if k in by else "" for k in ("chunks", "ts", "ch")]
                     for sc, by in argus.items()]))
    appends = [r for r in res if "append" in r]
    if appends:
        print("\nArgus appends: one exposure, one point per object\n")
        print(table(["store", "objects", "median", "per point"],
                    [[STORES[r["append"]], r["objects"], f"{r['median_ms']:g} ms", f"{r['ms_per_point']:g} ms"]
                     for r in appends]))


if __name__ == "__main__":
    main(sys.argv[1])
