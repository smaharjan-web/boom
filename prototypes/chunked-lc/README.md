# Light-curve storage for BOOM: measurements and a chunked prototype

This covers measurements of ClickHouse light-curve storage for
[boom-astro/boom#1065](https://github.com/boom-astro/boom/pull/1065), the three PRs into
`clickhouse_only_throughput` that came out of them, and a prototype that stores each
object's light curve as compressed chunks in MongoDB.

## Summary

- **Writes.** The ~190 ms ClickHouse write in the throughput table is the async-insert
  timer; plain inserts of a 100-alert flush take 8–44 ms
  ([smaharjan-web/boom#3](https://github.com/smaharjan-web/boom/pull/3)).
- **Reads.** On tables shaped like production, a 750-object read with `SELECT * ... FINAL`
  takes 6.4 s; naming the columns, replacing `FINAL` with `LIMIT 1 BY` and using 1024-row
  granules brings it to 0.28 s ([smaharjan-web/boom#4](https://github.com/smaharjan-web/boom/pull/4)).
- **Throughput.** In `tests/throughput` on a laptop with `--base-enrichment`, #2–#4 together
  finish the night 23% sooner at 10/4/10, and at 80/16/24 they finish it in 177 s where the
  baseline had not finished ingesting after 900 s.
- **Storage.** Float32 columns, ZSTD(3) and derived fields computed on read make the tables
  2.2x smaller than #1065's and 2.6x smaller than Mongo aux
  ([smaharjan-web/boom#2](https://github.com/smaharjan-web/boom/pull/2)).
- **Prototype.** Column-encoded chunks in MongoDB, compressed with zstd and a shared
  dictionary, take 56.5 MB for the 20k-object sample, against 156 MB for aux and 71.8 MB for
  ClickHouse with #4. On 500k objects MongoDB answers a 750-object read of chunks in 21–29 ms,
  against 78–272 ms for aux and 189–702 ms for ClickHouse; decoding in Python adds
  86–132 ms. On Argus-like light curves chunks are the smallest and the fastest to read.
  Appending to them directly costs 103–112 ms per exposure of 50 objects; an append-only
  buffer compacted into the chunks every few minutes brings that to 3.6–8 ms.

## Sample data

The measurements use 20,000 ZTF objects exported from production aux: 143,929 detections,
2,064,059 non-detections and 167,407 forced-photometry points, 2.38M in all, as Parquet
files with one row per aux array element. Production aux holds 254M ZTF objects in 2.04 TB.
The Parquet files, 88 MB, stay outside the repository since they are production data; I can
send them.

For reads I built 500k-object ClickHouse tables from 25 copies of the sample with prefixed
objectIds, with 10 parts per table: 4 merged parts split at the jd quartiles, so long-lived
objects span several, and 6 small parts repeating the last 30 days of 3% of the objects,
standing in for recent alerts that merges have not reached. Every read batch is 750 of those
recent objects, read from the three tables at once against ClickHouse 25.8.

## Writes (#3)

#1065 writes a worker's staged photometry with async inserts and `wait_for_async_insert = 1`.
The server holds async inserts for 50–200 ms (`async_insert_busy_timeout` adapts within that
range) to combine them, and the worker waits out that timer on a batch it has already
assembled from 100 alerts. With 10 workers flushing at once:

| rows per flush | async insert + wait (#1065) | plain insert (#3) |
|---|---|---|
| 48 | 182 ms median (p90 220) | 8 ms (p90 17) |
| 11,000 | 178 ms (p90 230) | 44 ms (p90 55) |

#3 sends `write_staged_photometry` as plain inserts. A plain insert returns once the rows can
be read, so each alert's photometry is still written before the alert. `insert_photometry`,
which the Kowalski stream calls once per object, keeps async inserts, since the server's
batching helps there.

## Reads (#4)

ClickHouse's primary index has one entry per granule, 8,192 rows by default, so a read of many
objects pays, for each object, one granule of every column it reads in every part, including
parts that hold none of the object's rows. Two things in #1065's queries multiply that cost:
`SELECT *` reads every column though enrichment uses 11, and `FINAL` reads several times more
rows and disables skip indexes. #4 makes three changes:

1. `fetch_ztf_lightcurves` names the columns it uses. Filter staging still reads every column,
   since a filter can use any field.
2. Repeats of a point are dropped with
   `ORDER BY objectId, jd, _version DESC LIMIT 1 BY objectId, jd`, which keeps the copy `FINAL`
   keeps: the earliest alert's, which has the highest `_version`.
3. Tables use `index_granularity = 1024` with `min_compress_block_size = 8192`. Without the
   second setting, reading a 1024-row granule still decompresses a 64 KB block per column.

750 objects from the 500k-object tables, one reader:

| read | `SELECT * FINAL` (#1065) | named columns, `FINAL` | named columns, `LIMIT 1 BY` | + 1024-row granules |
|---|---|---|---|---|
| enrichment and filter output (full history) | 6.35 s | 1.22 s | 0.33 s | 0.28 s |
| filter staging (every column, last 365 days) | 6.40 s | | 0.30 s | 0.17 s |
| rows read per query | 6.45M | 6.45M | 6.46M | 1.63M |

With 8 readers at once, enrichment reads go from 0.42 batches/s to 3.27 with `LIMIT 1 BY`
and 6.29 with the smaller granules; filter staging goes from 4.22 to 10.1 batches/s. The
smaller granules add 11% to disk.

A bloom-filter index on `objectId` saved almost nothing without `FINAL`, because a recently
alerting object has rows in most parts, and made `FINAL` reads 4x slower; #4 leaves it out.
Returning `RowBinary` in place of JSON cut the same read from 280 to 181 ms and the response
from 18 to 4.2 MB; that needs a RowBinary decoder in Rust, so it is a follow-up. These tables
fit in memory. At production size, about 0.8 TB in this layout on a host with 502 GB of RAM,
part of every read would come from disk, which I have not measured.

## Storage (#2)

On the 20k-object sample:

| layout | on disk | per point |
|---|---|---|
| Mongo aux, snappy (BOOM today) | 169.6 MB | 71 B |
| Mongo aux, zstd block compressor | 113.6 MB | 48 B |
| #1065 tables | 140.9 MB | 59 B |
| #2 | 64.6 MB | 27 B |
| #2 with #4's granules | 71.8 MB | 30 B |
| chunked prototype, MongoDB with its `_id` index | 56.5 MB | 24 B |

#2 stores the alert's single-precision fields as Float32, compresses every column with ZSTD(3)
with Delta first on ids and coordinates, and computes fluxes, SNRs, `band` and the
forced-photometry magnitudes on read as ALIAS columns. ClickHouse 25.8 parses about 1% of
shortest-form Float32 decimals to a neighbouring value, and many decimals written with an
exponent to a neighbouring Float32 or Float64; #2 therefore writes every float in positional
form (`photometry::write_row`), and a test checks every stored field bit for bit. Existing
tables keep their old layout until they are dropped and refilled. On these production
objects #1065's tables come to 1.2x smaller than aux, where your runs showed about 3x.

## Throughput harness on a laptop

I ran `tests/throughput` (night 20250311, 29,142 alerts, 6 consumers) on an Apple laptop with
Docker given 10 CPUs and 31 GiB, alternating `clickhouse_only_throughput` (7c31f0e) with a local
merge of #2, #3 and #4: twice at 10/4/10 and once at 80/16/24. With full enrichment the models
run on the CPU at about 58 alerts/s, so every run uses `--base-enrichment`. Stage times are the
harness's; query times come from ClickHouse's query log, leaving out the backfill's 28 inserts
per table. `throughput/run_all.sh` runs the same sequence.

| | baseline, 10/4/10 | #2+#3+#4, 10/4/10 | baseline, 80/16/24 | #2+#3+#4, 80/16/24 |
|---|---|---|---|---|
| ingested | 49 s, 41 s | 24 s, 29 s | unfinished after 900 s | 77 s |
| classified | 264 s, 260 s | 197 s, 197 s | | 78 s |
| filtered | 2 s, 2 s | 3 s, 2 s | | 2 s |
| harness wall time | 330 s, 317 s | 251 s, 247 s | | 177 s |
| photometry write, median (p90) | 84–93 ms (181–206 ms) | 12–15 ms (26–61 ms) | 648–755 ms (1.4–1.9 s) | 31–41 ms (0.66–0.87 s) |
| enrichment read of `prv_nondetections`, median (p90) | 1.18–2.12 s (6.6–6.7 s) | 126–166 ms (457–465 ms) | 3.26 s (36.5 s) | 349 ms (2.31 s) |
| `prv_candidates` read, median (p90) | 1.61–1.76 s (4.5–4.6 s) | 60–160 ms (580–597 ms) | 3.34 s (24.7 s) | 384 ms (2.39 s) |

The baseline's `prv_candidates` row mixes enrichment's reads with filter staging's, since both
use the same query; the patched branch's row is enrichment alone, and its filter staging reads
take 169–180 ms at the median at 10/4/10. Every baseline read carries a `jd >=` bound, negative
infinity for enrichment.

At 10/4/10 the patched branch finishes the night 23% sooner: it ingests 1.4–2.0 times faster
and classifies in 25% less time. The write wait explains only part of the ingest gain: at 90 ms
per 100-alert flush it costs each alert about 0.9 ms of the 14–17 ms an alert worker spends on
it. Every service here shares the same 10 CPUs, and the baseline's `FINAL` reads run alongside
ingest; a run with #3 alone would separate the two effects. At 80/16/24 the laptop is
overloaded: the baseline's writes take 0.7 s per flush and its reads 3 s at the median, and it
ingested only part of the night in 900 s, while the patched branch finished the night in 177 s.

Both 80/16/24 runs logged "cutout already exists" errors, 128 in the baseline's partial run and
2,262 in the patched run, and the 10/4/10 runs logged none. Each is an alert delivered a second
time, which points at the six consumers under load; #2–#4 do not change the consumer or the
cutout writes.

On your server the ratios differ. From your own numbers, #3 should raise the 10/4/10 run from
918 to about 1,050–1,100 alerts/s: each alert takes about 10.9 ms of worker time, 1.9 ms of it
the write wait, and a plain insert costs 0.1–0.4 ms per alert. A single consumer tops out near
your 1,076 alerts/s. At 80/16/24 the write is 2–3 ms of about 63 ms per alert, and the Mongo
crossmatch reads, which grew from 5–8 ms to 16–30 ms per catalog, look like the next limit. #4
matters most at production size: on the 500k-object tables, 8 readers with #1065's queries
manage 0.42 batches/s, about 315 alerts/s of light curves, a third of the 918 alerts/s in your
run.

## Chunked prototype

MongoDB reads an object with one lookup because its light curve sits in one document;
ClickHouse compresses well because it stores each field as a column. The prototype stores
each object's light curve as a few column-encoded, compressed chunks in MongoDB, to keep the
single lookup and gain most of the compression. One document per object would meet the 16 MB
document limit for Argus objects with hundreds of thousands of points, and every new point
would rewrite all of it, so each object is split into chunks.

### Layout

- **Collection.** One collection with an ordinary `_id` index. An object has one open chunk,
  `_id: {o: objectId, t: inf}`, which takes every new point, and any number of closed chunks,
  `_id: {o: objectId, t: first jd}`, compressed once and never rewritten. A clustered
  collection, stored in `_id` order, answers `_id $in` with one scan from the smallest key in
  the list to the largest: on 500k objects it examined 199,469 documents to return 750, and
  made a 750-object read take 388 ms in MongoDB, against 21 ms with the ordinary index.
- **Reads.** The open chunk lists its object's closed chunks with their jd ranges. A read
  fetches a batch's open chunks with one `_id $in` and the closed chunks it needs with a
  second; a windowed read fetches only the closed chunks that overlap the window.
- **Closing.** When an open chunk passes `max_points`, its points older than `repeat_window`
  days before its newest point move into closed chunks of at most `max_points` points each.
- **Repeats.** Alerts resend at most `repeat_window` days of history (30 for ZTF), so a point
  older than that reaching the writer is a repeat and is dropped. Points inside the window are
  matched by jd against the open chunk, and the stored copy wins, as `FINAL` keeps the
  earliest alert's copy.
- **Writes.** A writer reads a batch's open chunks, merges the new points, re-encodes and
  writes them back with a version check on `v`. BOOM main already does a read-then-write
  for aux: it reads the stored jds and version, then pushes the new points.

### Encoding

Inside a chunk each series (`prv_candidates`, `prv_nondetections`, `fp_hists`) is stored
column by column, without the derived fields, which are computed on read as in #2.

1. **Per-column transform.** Each numeric column uses whichever of two transforms compressed
   smaller on the sample: *delta*, the difference between each value's bits and the previous
   value's, with the sign folded into the low bit, which suits `jd`, `pid`, `candid`, `ra` and
   `dec`; or *raw*, the bits unchanged, which suits noisy values such as magnitudes.
2. **Byte shuffle.** Both transforms then group the first bytes of every value, then the second
   bytes, and so on, so the slowly changing high bytes form long runs.
3. **Other types.** Booleans are bit-packed; strings are a per-chunk list of distinct values
   with 1–2 byte codes; nulls are a bitmap per column, with null slots repeating the previous
   value.
4. **zstd.** The encoded chunk is compressed with zstd and a 110 KB dictionary trained on
   4,000 sample objects. ZTF chunks are a few KB, too small for zstd to learn much from alone;
   the dictionary supplies the patterns shared across objects, which ClickHouse finds by
   compressing many objects' rows together. Open chunks use level 3, since every alert
   rewrites them; closed chunks use level 19.

### Results

- **Codec.** All 20k sample objects decode bit for bit. They take 437.7 MB encoded and 53.1 MB
  after zstd level 3 with the dictionary, and 48.7 MB at level 19. Python encodes, decodes and
  compares the 20k objects in 15 s, under 0.8 ms per object.
- **Store.** An alert-by-alert replay of 2,000 objects, 56,451 alerts each carrying the last 30
  days of history and everything since the object's previous alert, reads back identical to
  the sample with repeats of a jd collapsed, at `max_points` 4096 (9 closed chunks) and 64
  (9,019 closed chunks).

The benchmarks below ran after the throughput runs, with every store in the same Docker VM on
the laptop (MongoDB 8.2, ClickHouse 25.8) and the data in memory. The clients are Python, and
chunks use `max_points` 4096. A chunk read's time includes decoding with numpy, 0.11–0.18 ms
per object; the figure in parentheses is the time inside the MongoDB calls. Aux's database
time includes pymongo's BSON decoding, written in C, and ClickHouse's is the whole request,
which formats JSON on the server as #4's reads do. Reads take 750 objects per batch; on the
500k-object stores these are drawn from the 3% of objects with recent rows in ClickHouse's small
parts, the same objects for every store.

| ZTF size | 20k objects | 500k objects |
|---|---|---|
| chunks, MongoDB with its `_id` index | 56.5 MB (24 B per point) | 1.43 GB |
| aux, as loaded here | 156.3 MB (66 B per point) | 3.91 GB |
| ClickHouse, #4 layout | 71.8 MB (30 B per point) | 1.82 GB |

The 500k-object ClickHouse tables include the six small parts of repeated recent rows. The
sample's aux documents average 7.8 KB per object, close to production's 8.0 KB (2.04 TB over
254M objects); at the sample's 2.8 KB per object, production would take about 0.7 TB as chunks.

| ZTF read, 500k objects | chunks | aux | ClickHouse |
|---|---|---|---|
| full history, every column, 1 reader | 130 ms (21 ms) | 300 ms (272 ms) | 702 ms |
| enrichment columns, 1 reader | 115 ms (29 ms) | 145 ms (135 ms) | 276 ms |
| last 365 days, every column, 1 reader | 154 ms (22 ms) | 81 ms (78 ms) | 189 ms |
| 8 readers, batches/s: full, enrichment, 365 days | 32.4, 45.3, 31.9 | 7.9, 17.0, 21.1 | 1.8, 6.5, 9.0 |

MongoDB answers the chunk read in 21–29 ms whatever the columns or window, since it returns a
few compressed documents per object; with 8 readers chunks sustain 1.5–4 times aux's batches
per second and 3.5–18 times ClickHouse's. The 365-day read is the one case aux wins end to end:
its `$filter` returns only the last year, while the chunk reader decodes whole chunks in Python
and then drops the older points. At 20k objects the chunk and aux reads are within 10% of these
figures, while ClickHouse's are 1.3–2.2 times faster there, since each object's rows sit in one
part there and in ten here.

| ZTF write, 143,934 alerts into empty stores | chunks | aux | ClickHouse (#3) |
|---|---|---|---|
| database time per 100-alert batch, 1 writer, median (p90) | 36 ms (59 ms) | 87 ms (176 ms) | 51 ms (88 ms) |
| the same, 8 writers | 18 ms (31 ms) | 39 ms (68 ms) | 58 ms (121 ms) |
| alerts/s, one Python writer | 847 | 802 | 760 |

Each store writes the way BOOM would: chunks read the batch's open chunks, merge and write
them back; aux reads the stored jds and pushes only the new points, as BOOM main does; and
ClickHouse takes one plain insert per table of every row the alerts carry, repeats included,
as in #3. The alerts/s include each client's Python encoding, 70% of a chunk batch's time,
half of a ClickHouse batch's and a quarter of an aux batch's. With 8 writers each writer's
100-alert batch spans fewer objects, so batch times compare across stores at the same writer
count only.

### Decoding

`bench_decode.py` times decoding on one core, best of three passes, for every sample object as
one open chunk and for 678 closed chunks of 4096 points from the Argus benchmark below:

| chunk | points | compressed / raw | zstd | every column | enrichment columns | per point |
|---|---|---|---|---|---|---|
| ZTF sample object, open | 119 | 2.7 / 21.9 KB | 9 µs | 133 µs | 86 µs | 1.1 µs |
| Argus, closed | 4,096 | 56.4 / 184.4 KB | 83 µs | 297 µs | | 72 ns |

zstd is a C library, which a Rust decoder would call as well, so the rest is the Python and
numpy work on columns: 124 µs for a ZTF object and 214 µs for an Argus chunk. Per point a ZTF
object costs 15 times an Argus chunk, since its 119 points are split over three series and most
of its time goes to the fixed cost of each numpy call. On Argus's long columns numpy transforms
0.86 GB/s; at that speed a ZTF object would decode in about 35 µs, and a 750-object read in
26 ms against 100 ms now, and a Rust loop doing the transforms in one pass should beat it. At
Python's speed decoding adds 0.13 ms to an alert, about 1% of the 10.9 ms each alert takes on
your server, and the ZTF read benchmarks above include it.

### Costs

- Every write rewrites the object's open chunk; for ZTF that is a few KB. For Argus it is tens
  of KB, which the append buffer below rewrites once per compaction.
- MongoDB cannot query inside chunks, so filters get decoded light curves staged into their
  input, as #1065's `LightcurveStager` does for ClickHouse.
- The API, Babamul and boompy need the decoder, and the zstd dictionary needs a version number
  and permanent storage.
- A query across objects, such as every point last night brighter than 18 mag, reads every
  chunk. ClickHouse can keep a copy of the light curves for those, outside the hot path, and
  compute metrics for filters from it, as in
  [Metrics for filters from ClickHouse](#metrics-for-filters-from-clickhouse).

### Argus

At 60 s cadence a source gains about 480 points per 8-hour night, about 12k per month over 26
nights; at 1 s cadence it gains about 29k per night, about 115k per month over 4 nights. A
source up all night gains about 130k points a month and can pass a million in a year. In
today's aux layout each point is a BSON subdocument repeating every field name; a ten-field
point takes about 150 bytes, so 16 MB fills at about 100k points.

Chunks keep every document small whatever the history: a closed chunk holds at most
`max_points` points, 60 KB at most in the benchmark below, and the open chunk holds up to
`max_points` points plus those inside `repeat_window`, set to an hour for Argus. Enrichment and
filters would read raw chunks for a recent window and a per-night summary series for older
history, which bounds the read whatever the history length.

MongoDB's time-series collections store points in buckets per object, compressed by column,
and are the obvious comparison; they have no unique index, so the writer has to drop repeats
itself. ClickHouse's cost per object spreads over many points in a dense series, so it does
better on Argus than on ZTF.

`argus_data.py` generates Argus-like light curves: four 1 s nights and 26 60 s nights a month,
each object up for 3–9 hours a night, zero point, seeing and sky shared by every object in an
exposure, and Poisson-like flux noise. `bench_argus.py` compares chunks, a time-series
collection and a ClickHouse table (`ORDER BY (objectId, jd)`, Delta and ZSTD codecs,
1024-row granules) on 50 objects over 3 months, 13.8M points, about 280k per object.

| Argus | chunks | time series | ClickHouse |
|---|---|---|---|
| size | 202.6 MB (14.7 B per point) | 448.0 MB (32.4 B) | 251.1 MB (18.2 B) |
| one object, full history | 55 ms (30 ms) | 1,082 ms | 112 ms |
| one object, last 30 days | 19 ms (11 ms) | 339 ms | 41 ms |
| 50 objects, last night | 25 ms (16 ms) | 77 ms | 16 ms |
| 50 objects, last 30 days (4.7M points) | 917 ms (467 ms) | 27,332 ms | 1,705 ms |
| append one exposure, 50 objects | 77 ms (42 ms) | 6.3 ms | 4.7 ms |
| the same, 256-point open chunks | 30 ms (16 ms) | | |

Chunks are the smallest and read fastest, apart from one night of 50 objects, where a chunk
read decodes each object's whole open chunk and ClickHouse returns the 17.5k points in 16 ms.
The time-series collection takes about twice the space of the others and reads 3–30 times
slower than chunks, since MongoDB unpacks every bucket into one document per point. Appends
are where chunks lose: every append rewrites each object's open chunk, up to 4096 points, so
one exposure for 50 objects takes 77 ms, 42 ms of it in MongoDB, against 5–6 ms for the other
two. 256-point open chunks bring it to 30 ms, still five to six times theirs. An append-only
buffer in front of the chunks, compacted on a timer as ClickHouse merges its parts, takes
these rewrites off the append path; the next section measures it.

### Argus append buffer

`BufferedStore` in `lcchunk.py` puts an append-only buffer in front of the chunks:

- **Append.** Each point becomes one document in a second collection, `{name}_buf`, holding
  the point as a fixed-width binary row (127 bytes of BSON per Argus point with its keys). A
  unique index on object, series and jd keeps the first copy of a resent point.
- **Compaction.** A job reads the buffered points 500 objects at a time, merges them into the
  chunks with `Store.append`, which drops points the chunks already hold, and deletes them
  from the buffer. Each compaction rewrites an object's open chunk once, whatever number of
  exposures it carries. It can leave the most recent minutes in the buffer, so resends inside
  that window stop at the buffer's index. A compaction that dies after writing chunks and
  before deleting from the buffer leaves points that the next one moves again and
  `Store.append` drops. Compaction is written for one job at a time.
- **Read.** A read merges chunks and buffer, keeping the chunk's copy of a jd found in both.

`check_buffer.py` feeds Argus-like objects one minute of exposures at a time, each alert
resending the last five minutes, and compares reads with the truth, bit for bit, before and
after every compaction and after every 97th alert batch. On 3 objects over 9 nights, two of
them at 1 s cadence (141,447 points), all 2,012 reads match in two setups: 256-point chunks
compacted every 30 minutes with the buffer emptied each time, and 4096-point chunks compacted
every 15 minutes with the last 10 minutes kept in the buffer. In the second, the buffer's index
drops every resend, and exactly the 141,447 points reach the chunks. One step replays a
compaction that wrote its chunks and stopped before the delete.

`bench_argus.py night` copies the 3-month, 50-object chunk store and appends the next night one
exposure at a time, one point per object: 3 hours at 60 s cadence (180 exposures) or 30 minutes
at 1 s cadence (1,800 exposures). It compacts on a timer and reads the current night of all 50
objects with the buffer at its fullest, just before each compaction, and again just after.
Appending straight to the chunks gives the baseline in the same run. "Per exposure" is all
appends and compactions divided by the exposures.

| Argus night, 50 objects | per exposure | append (MongoDB) | compaction (MongoDB), points | current night, buffer full / after compaction |
|---|---|---|---|---|
| 60 s, straight to chunks | 112 ms | 108 ms (69 ms) | | 30 ms |
| 60 s, compact every 10 min | 15.9 ms | 4.4 ms (1.9 ms) | 105 ms (64 ms), 500 | 34 / 28 ms |
| 60 s, every 30 min | 8.0 ms | 3.3 ms (1.8 ms) | 117 ms (77 ms), 1,500 | 38 / 30 ms |
| 60 s, every 60 min | 5.9 ms | 3.3 ms (1.7 ms) | 123 ms (81 ms), 3,000 | 41 / 27 ms |
| 1 s, straight to chunks | 103 ms | 105 ms (59 ms) | | 45 ms |
| 1 s, compact every 1 min | 5.5 ms | 2.6 ms (1.3 ms) | 141 ms (89 ms), 3,000 | 45 / 35 ms |
| 1 s, every 5 min | 3.6 ms | 2.5 ms (1.1 ms) | 237 ms (178 ms), 15,000 | 76 / 37 ms |
| 1 s, every 10 min | 3.7 ms | 2.7 ms (1.3 ms) | 368 ms (306 ms), 30,000 | 125 / 41 ms |

Through the buffer an exposure takes 2.5–4.4 ms to append, below the time-series collection's
6.3 ms and ClickHouse's 4.7 ms measured above. A compaction that moves a few points per object
costs about one direct append, 105–141 ms, since its cost is rewriting each open chunk once, so
the cost per exposure falls as the interval grows: 6–8 ms at 60 s cadence with compaction every
30–60 minutes, and 3.6 ms at 1 s cadence with compaction every 5 minutes, 14–28 times below
direct appends. Past 5 minutes at 1 s cadence, compaction grows with the points it moves and
saves nothing more.

Reads pay for what waits in the buffer. Each buffered point is a document, about 3 µs to fetch
and unpack in Python, so 30,000 buffered points (1 s cadence, 10 minutes) bring the
current-night read of 50 objects to 125 ms, against 41 ms after compaction. At 60 s cadence the
buffer adds 6–14 ms. Full-history and 30-day reads stay within about 20% of the direct runs'.

Compaction costs 2.1–2.8 ms per object when each object brings 10–60 points, and 7.4 ms when it
brings 600, 60–85% of it in MongoDB reading and rewriting open chunks. One process compacts
about 400 objects a second at these rates, so at Argus's object counts compaction needs many
workers, and smaller open chunks would shorten each rewrite.

## Metrics for filters from ClickHouse

Filters use three kinds of light-curve metrics, which differ in whether they need the alert
being filtered and whether they span one object or many:

1. **Per-object metrics that include the current alert.** Rise and fade rates, the peak, days
   since peak, detection counts and the last non-detection before discovery need the point the
   alert brings. Enrichment computes them in Rust from the light curve it reads for the alert
   and stores them with the alert, where filters match on fields such as
   `properties.photstats.r.fading.rate`.
2. **Slow-changing metrics of one object.** An object's quiescent level and scatter over years,
   its period, its past outbursts and how often it alerted last year tolerate minutes to hours
   of delay. The Argus compaction job already decodes each object's open chunk and can compute
   its per-night summary there; ClickHouse can compute the rest.
3. **Metrics across objects.** Alert counts per exposure and CCD quadrant, with the fraction of
   objects that changed together, flag bad subtractions; the typical scatter at a given
   magnitude in a field gives a baseline against which a filter can score an object's
   variability; alert rates per field, per night and around a position give context. Each of
   these reads many objects' rows at once, which suits ClickHouse's column layout.

ClickHouse computes the second and third kinds from its copy of the light curves, on a schedule
or with materialized views, and writes the results into small MongoDB collections keyed by
objectId, exposure (`pid`) or field. Filter pipelines join them with `$lookup`, as they join aux
today; #1065's `src/filter/ztf_lightcurves.rs` already stages light curves into a collection
that pipelines join the same way. ClickHouse stays off the alert path: while it lags or stops,
alerts keep flowing and the metrics age. Each metrics document records the last jd it covers,
`through_jd`, so a filter can require recent metrics and its result can be traced to the
metrics it saw.

Per-exposure metrics are complete once the last of the exposure's alerts arrives, while filters
run on each alert as it arrives, so these metrics apply to later exposures, or to the current
one in a second filter pass.

## Files

| file | contents |
|---|---|
| `lcchunk.py` | chunk encoding and decoding (`Codec`), the MongoDB store (`Store.append`, `Store.read`) and the append buffer (`BufferedStore`) |
| `ztf_data.py` | the ZTF sample as per-object columns, codec and dictionary training, the alert replay |
| `check.py` | lossless checks of the codec and of the store after a replay |
| `bench_ztf.py` | ZTF reads and writes against chunks, aux documents and ClickHouse |
| `argus_data.py`, `bench_argus.py` | synthetic Argus light curves and their benchmark, including the night replay through the buffer |
| `check_buffer.py` | lossless check of the append buffer through resends and compactions |
| `bench_decode.py` | decoding time per chunk, zstd and column transforms separately |
| `summarize.py` | markdown tables from the benchmarks' JSON lines |
| `throughput/run_one.sh`, `run_all.sh`, `no-build.yaml` | the `tests/throughput` runs above: one run with its ClickHouse query-log summary, and baseline and patched runs alternated |

## Running

```bash
uv sync
export MONGO_URI="mongodb://USER:PASSWORD@127.0.0.1:27017/?authSource=admin"
export CH_USER=... CH_PASS=...            # ClickHouse over HTTP on 127.0.0.1:8123
export ZTF_SAMPLE=/path/to/sample         # prv_candidates.parquet, prv_nondetections.parquet, fp_hists.parquet; default ./sample
export WORK=/path/to/cache                # cached tables, codec, dictionary and Argus data; default ./work
```

```bash
uv run python check.py 4096 64                      # codec on every object; store at two chunk sizes
SUBSET=2000 uv run python check.py 4096             # codec on every object; store on the first 2,000
uv run python bench_ztf.py load-chunks chunks20k 1 4096
uv run python bench_ztf.py load-aux aux20k
uv run python bench_ztf.py read chunks chunks20k enrich 8   # all | enrich | window; 8 readers
uv run python bench_ztf.py write chunks chunks_w 1 20000
uv run python bench_argus.py gen 50 3                # 50 objects, 3 months
uv run python bench_argus.py load chunks argus_chunks 4096
uv run python bench_argus.py read chunks argus_chunks
uv run python bench_decode.py 10 4096               # ZTF objects; closed chunks of 10 Argus objects
uv run python check_buffer.py 3 9                    # 3 objects, 9 nights
uv run python bench_argus.py night argus_chunks 1 30 5   # 1 s cadence, 30 minutes, compact every 5
uv run python summarize.py results.jsonl            # the benchmarks' JSON lines, saved from stdout
```

The throughput runs need each branch's image built and tagged, then a directory whose `data/`
holds the throughput alerts:

```bash
docker build -t boom-astro/boom:tput-base /path/to/baseline/worktree
docker build -t boom-astro/boom:tput-fixed /path/to/patched/worktree
DATA_DIR=/path/to/throughput-data throughput/run_all.sh /path/to/baseline/worktree /path/to/patched/worktree
```

## Still to do

- Measure reads from disk, for ClickHouse and for chunks, with data larger than memory.
- Write the codec in Rust; at Python's speed, decoding is most of a chunk read, and at numpy's
  speed per byte a ZTF object would decode in about a quarter of its time today.
- For Argus: compaction spread over many workers at Argus's object counts, the per-night
  summary series, and `jd` stored as differences of differences, which is nearly free at a
  fixed cadence.
- A first cross-object metric for filters, such as alert counts per exposure and CCD quadrant,
  computed in ClickHouse and joined by a filter from MongoDB.
- A throughput run with #3 alone, to separate the write and read effects, and a look at the
  repeated deliveries at 80/16/24.
