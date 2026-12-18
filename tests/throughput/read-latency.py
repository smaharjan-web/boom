"""Times a Babamul object read against the API reading light curves from
MongoDB and, if asked, the one reading them from ClickHouse, on the same objects."""
# /// script
# requires-python = ">=3.13,<3.15"
# dependencies = ["httpx"]
# ///

import argparse
import asyncio
import json
import os
import statistics
import time

import httpx

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("object_ids", help="File with one objectId per line.")
parser.add_argument("output", help="Where to write the results as JSON.")
parser.add_argument("--concurrency", type=int, default=1)
parser.add_argument("--warmup", type=int, default=50, help="Untimed reads per API first.")
parser.add_argument(
    "--apis",
    default="mongo,clickhouse",
    help="Comma-separated APIs to time, from mongo and clickhouse.",
)
args = parser.parse_args()

PORTS = {
    "mongo": os.environ.get("API_MONGO_PORT", "14001"),
    "clickhouse": os.environ.get("API_CLICKHOUSE_PORT", "14002"),
}
APIS = {name: f"http://127.0.0.1:{PORTS[name]}" for name in args.apis.split(",")}
TOKEN = os.environ["BABAMUL_TOKEN"]
CURVES = ("prv_candidates", "prv_nondetections", "fp_hists")

with open(args.object_ids) as f:
    object_ids = [line.strip() for line in f if line.strip()]


async def read(client, base, object_id):
    start = time.perf_counter()
    resp = await client.get(f"{base}/babamul/surveys/ztf/objects/{object_id}")
    elapsed_ms = (time.perf_counter() - start) * 1000
    resp.raise_for_status()
    data = resp.json()["data"]
    return elapsed_ms, [len(data[c]) for c in CURVES]


async def run(client, name, ids):
    sem = asyncio.Semaphore(args.concurrency)

    async def one(object_id):
        async with sem:
            return object_id, await read(client, APIS[name], object_id)

    start = time.perf_counter()
    results = await asyncio.gather(*(one(i) for i in ids))
    return time.perf_counter() - start, dict(results)


def summary(wall_s, results):
    ms = sorted(r[0] for r in results.values())
    q = statistics.quantiles(ms, n=100)
    return {
        "reads": len(ms),
        "reads_per_s": round(len(ms) / wall_s, 1),
        "mean_ms": round(statistics.fmean(ms), 2),
        "p50_ms": round(q[49], 2),
        "p90_ms": round(q[89], 2),
        "p99_ms": round(q[98], 2),
        "max_ms": round(ms[-1], 2),
    }


async def main():
    headers = {"Authorization": f"Bearer {TOKEN}"}
    limits = httpx.Limits(max_connections=args.concurrency)
    async with httpx.AsyncClient(headers=headers, timeout=60, limits=limits) as client:
        for name in APIS:
            await run(client, name, object_ids[: args.warmup])
        # Alternated, so neither API always reads what the other just cached.
        timed = {}
        for name in [*APIS] * 2:
            wall_s, results = await run(client, name, object_ids)
            timed.setdefault(name, []).append((wall_s, results))

    out = {"objects": len(object_ids), "concurrency": args.concurrency}
    for name, passes in timed.items():
        out[name] = summary(passes[-1][0], passes[-1][1])
    counts = {name: passes[-1][1] for name, passes in timed.items()}
    first = next(iter(counts.values()))
    out["points_per_object_mean"] = round(
        statistics.fmean(sum(r[1]) for r in first.values()), 1
    )
    if len(counts) > 1:
        differing = [i for i in object_ids if len({tuple(c[i][1]) for c in counts.values()}) > 1]
        out["objects_with_different_points"] = len(differing)
        out["examples_with_different_points"] = differing[:10]

    with open(args.output, "w") as f:
        json.dump(out, f, indent=2)
    print(json.dumps(out, indent=2))


asyncio.run(main())
