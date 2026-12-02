# Top-N search prototype report

On the 32-archive HDFS error search, adaptive batching delivered the complete top-50 table
in **1.789 s**, compared with **1.942 s** for fixed doubling and **1.790 s** for exhaustive
search. Adaptive used three hit batches instead of four and beat fixed in all six paired
repetitions. Full-query completion was 1.838 s adaptive, 1.984 s fixed, and 1.793 s flat.
The policy helps when it eliminates a scheduling round. It can cost time when its estimate
dispatches extra archives.

## What changed

The first prototype doubled the number of archives after each inconclusive batch. Its top-50
HDFS error search visited the same 32 archives as a flat search and took 4.929 s to deliver
the table, compared with 2.355 s for flat search. That observation motivated a new question.
When the first few archives return too few hits, can their yield tell CLP how much work to
submit next? [Original HTTP trials](tools/scripts/top-n-benchmark/results/http-combined.jsonl)

The new comparison runs three plans. **Flat** searches every archive and publishes when the
root succeeds. **Fixed** keeps the original doubling and independent hit publication.
**Adaptive** uses the last completed batch’s hit yield while the table is underfilled. Once
the table fills, it removes the suffix of archives that cannot enter the top N. Fixed and
adaptive have identical task-depth limits, timeline requirements, and API behavior. Their
comparison measures the combined effect of the width estimate, the additional suffix pruning,
and the query used to read progress from MongoDB. The adaptive implementation is local commit
`5ea03d00` on `early-termination/prototype`. [Design](query-early-termination.md)

## What we measured

The controlled corpus has 24 archives of 8,192 records each. We requested 50 rows for both a
frequent error and a single match in the oldest archive, 10 rows for a query with no matches,
and one row for a timestamp tied across archive boundaries. A fifth query targets only
worker 19. All 8,192 records in the fifth-newest archive match, and both pilot archives
return zero hits. This tests what a wide
second batch costs when recent archives give a poor estimate.

The HDFS sample contains 32 archives selected across the end-time range of 658 existing
archives. It spans 28,678,263 events, 10,019,402,439 uncompressed bytes and 238,890,153
compressed bytes. One query matches all events and the other matches 445 error messages.
The error query uses `message:"* ERROR *"`. Both HDFS queries request the newest 50 rows
and one-minute timeline buckets. The engine driver and the HTTP stack use the same immutable
archives and packaged `clp-s` binary. Its SHA-256 is
`2eae58ca4465f886a6ea45a113e2ea439026bb259500211d38c5c47cf1640aba`.
[Fixture manifest](tools/scripts/top-n-benchmark/results/fixtures.json)

The integrated client starts its timer before submitting the query. It reads both event
streams concurrently. **Table** is the time until the hit stream ends, including the case of a
final empty table. **Complete** includes the timeline stream and confirmation of SQL success.
Each plan gets four worker slots on one shared host. Both tree policies start with two archives.
The scan logger records actual archive commands. Inspecting Spider’s stored graphs after each
timed request gives the number of hit tasks in each batch. Browser rendering is outside the
timed path. All three policies ran against the same release coordinator (SHA-256 prefix
`50ed89b802b633d0`) and task package (`48942fb68ff19cc8`) with Spider at `56de3d7c`. The
archive-engine and HTTP measurements ran separately on the shared 32-logical-CPU Xeon E5-2630
v3 host. An initial warm-up exposed a worker using an earlier task package. We discarded that
attempt and verified the recorded widths after restarting the workers. A later run stopped on
HTTP 500 when its MongoDB process exited with code 139. The cause was undetermined. The
reported series restarted from warm-up with a 1 GiB WiredTiger cache for all three policies. [HTTP driver](tools/scripts/top-n-benchmark/http_benchmark.py) ·
[Stack settings](tools/scripts/top-n-benchmark/stack-config.json) ·
[Binary hashes and run environment](tools/scripts/top-n-benchmark/results/adaptive-http-environment.json)

## End-to-end results

Each cell gives median **table / complete** time in seconds, measured through the query API.
We discarded one warm-up for each case and policy. Across the six measured repetitions we
used each ordering of the three policies once. All 147 combined requests, including warm-ups,
matched the exhaustive reference for the ordered hits and every timeline bucket. In all 42
measured adaptive requests and all 42 fixed requests, SQL still showed the query running after
the client had read the last hit. Flat search waited for overall success. [Combined HTTP trials](tools/scripts/top-n-benchmark/results/adaptive-http-combined.jsonl)

| Combined query | Flat (s) | Fixed (s) | Adaptive (s) |
| --- | ---: | ---: | ---: |
| HDFS, errors | 1.790 / 1.793 | 1.942 / 1.984 | 1.789 / 1.838 |
| HDFS, match all | 14.194 / 14.224 | 2.455 / 2.936 | 2.272 / 2.785 |
| Controlled, frequent error | 0.524 / 0.529 | 0.450 / 0.505 | 0.410 / 0.459 |
| Controlled, matches in fifth archive | 0.390 / 0.393 | 0.364 / 0.395 | 0.387 / 0.429 |
| Controlled, one old match | 0.453 / 0.456 | 0.521 / 0.545 | 0.472 / 0.521 |
| Controlled, timestamp tie | 0.548 / 0.551 | 0.432 / 0.488 | 0.398 / 0.452 |
| Controlled, no matches | 0.367 / 0.376 | 0.508 / 0.575 | 0.456 / 0.540 |

On HDFS errors, adaptive reduced median table latency by **7.9%** relative to fixed. Across
paired repetitions it saved 0.075–0.420 s, with a median paired saving of 0.144 s. Its table
latency was essentially level with flat search, while the exhaustive timeline kept the full
adaptive query about 45 ms behind flat. The original 4.929 s fixed median came from a
different benchmark session. The comparison here uses the fresh control runs.

On HDFS match-all, both tree policies finished the hit search after two archives and counted
all 32 for the timeline. Here the scan reduction explains why both tree policies delivered their tables much
earlier than flat search. Both chose the same batch width, so the timing difference between
them has another cause. The adaptive hit stream finished a median of 0.534 s before the timeline
stream on match-all and 0.056 s before it on errors. In the fifth-archive workload, fixed was
faster in all six paired runs.

### Hit-only search

Omitting the timeline isolates the effect on jobs that finish as soon as their table is ready.
For the single old match, median table latency fell from **0.405 s fixed to 0.358 s adaptive**.
Flat search still finished sooner at 0.239 s because it could dispatch all 24 archives at
once. On dense data the two tree policies were effectively tied at 0.267 s fixed and 0.269 s
adaptive, versus 0.359 s flat. Adaptive opened four archives and fixed opened six, but they
both needed two batches. All 42 hit-only trials matched the reference. [Hit-only HTTP trials](tools/scripts/top-n-benchmark/results/adaptive-http-hit-only.jsonl)

## Why the batch widths changed

Each number in the table is the width of one completed hit batch. The timeline still scans
all 32 HDFS archives or all 24 controlled archives for every combined query.

| Query | Fixed hit batches | Adaptive hit batches |
| --- | --- | --- |
| HDFS, match all | 2 | 2 |
| HDFS, errors | 2 → 4 → 8 → 18 | 2 → 18 → 12 |
| Controlled, frequent error | 2 → 4 | 2 → 2 |
| Controlled, matches in fifth archive | 2 → 4 | 2 → 8 |
| Controlled, one old match | 2 → 4 → 8 → 10 | 2 → 8 → 14 |
| Controlled, timestamp tie | 2 → 4 | 2 → 2 |
| Controlled, no matches | 2 → 4 → 8 → 10 | 2 → 8 → 14 |

For the HDFS errors, the first two archives yielded five hits. The estimate called for 18 more
archives, but those produced just seven new hits. The next decision sent all 12 remaining archives.
The policy removed one scheduling round without saving an archive scan. A replay of the same
archives one at a time showed that the timestamp proof first held at archive 28. Archives 29–32
had already been dispatched in the final adaptive batch. The estimate can save a pause at the
cost of passing the earliest possible stopping point.

A different mechanism explains the dense and tied cases. The first two archives filled the
table and the timestamp proof left just two more eligible archives. Adaptive opened exactly
those two while fixed doubling opened four. For the query that matches only the fifth archive,
the empty first batch instead caused adaptive to open eight more. Fixed found the same answer
in six total scans. This is the cost of widening on a small sample that misses a cluster.

## Archive-engine comparison

The engine driver runs real `clp-s` processes and MongoDB queries, without Spider or the HTTP
API. It allows up to two count tasks to occupy its four slots while hit work is pending. Each
cell gives median **table / complete** seconds across three measured runs, after one warm-up per
policy. Each policy occupied each timing position once. All three returned identical ordered
hit IDs and bucket counts. [Combined engine trials](tools/scripts/top-n-benchmark/results/engine-adaptive-combined.jsonl) ·
[Hit-only engine trials](tools/scripts/top-n-benchmark/results/engine-adaptive-hit-only.jsonl)

| Combined query | Flat (s) | Fixed (s) | Adaptive (s) |
| --- | ---: | ---: | ---: |
| HDFS, match all | 13.047 / 13.047 | 0.690 / 2.528 | 0.682 / 2.537 |
| HDFS, errors | 1.482 / 1.482 | 1.136 / 1.433 | 0.923 / 1.383 |
| Controlled, frequent error | 0.387 / 0.387 | 0.116 / 0.231 | 0.084 / 0.195 |
| Controlled, matches in fifth archive | 0.251 / 0.251 | 0.089 / 0.184 | 0.121 / 0.218 |
| Controlled, one old match | 0.239 / 0.239 | 0.197 / 0.292 | 0.166 / 0.274 |
| Controlled, timestamp tie | 0.363 / 0.363 | 0.098 / 0.204 | 0.083 / 0.212 |
| Controlled, no matches | 0.180 / 0.181 | 0.165 / 0.235 | 0.151 / 0.226 |

On HDFS errors, removing a batch reduced median table time from 1.136 to 0.923 s and median
completion time from 1.433 to 1.383 s. In the fifth-archive case, the four extra scans raised
both medians. Hit-only median completion on dense data was 0.243 s flat, 0.090 s fixed, and
0.091 s adaptive. For the single old match the corresponding times were 0.136, 0.169, and
0.160 s. The integrated run includes Spider’s dispatch decisions and scheduling cost on top of
the archive work.

## Correctness and recovery

We compared ordered pairs of timestamp and event identity and the complete ordered sequence
of bucket timestamps and counts. For the controlled data we derived the expected values from
the input generator. For HDFS we also checked both histograms against the original ingestion
summaries for the selected archives. The exhaustive engine supplied the HDFS hit reference.
The equality case matters here. Four controlled archives can supply the same newest timestamp.
The first two can fill a top-1 request, but only after opening the next batch did the worker
have enough information to return the same winning ID as exhaustive search.
[Archive manifest](tools/scripts/top-n-benchmark/results/fixtures.json) ·
[Independent reference values](tools/scripts/top-n-benchmark/results/oracle-adaptive.json)

In the original evaluation, a two-dataset fixture checked an archive with a missing timestamp.
After searching the first dataset, the two candidate timestamps were 7,000 and −5,000 ms. The
second archive reported an end of −20,000 ms but also contained a record that CLP emitted at
zero. Using the raw archive end skipped that record and returned the wrong second row.
The conservative bound of zero forced the extra search. Both the ordered IDs and all four
timeline buckets matched the input-derived answer. This check used real compression, search
and MongoDB with the engine driver. [Two-dataset fixture and results](tools/scripts/top-n-benchmark/results/timestamp-bounds.json)

To exercise publication independently of scheduler timing, we held one count task open in the
worker wrapper. The API delivered all 50 dense hits while SQL still showed the query running.
It also delivered a successful empty table for a zero-match query. Restarting the CLP
coordinator at that point reattached it to the same Spider root and the query finished with
the expected histogram. Forcing the held count task to fail through its retries, or cancelling
the root through the API, caused the timeline request to return HTTP 500. In both cases a fresh
early-hit request still returned the original rows.
[Adaptive publication and recovery trials](tools/scripts/top-n-benchmark/results/adaptive-publication.jsonl)

A different fault injected a worker error immediately after one archive command successfully wrote its hits.
Spider ran that archive twice. The final table and all 24 timeline buckets still matched the
reference. When the hit task exhausted its retries or the user cancelled before publication,
the early-hit endpoint returned HTTP 500. Together these tests exercise both sides of the point
at which CLP promises a final table. [Adaptive hit retry and cancellation trials](tools/scripts/top-n-benchmark/results/adaptive-hit-faults.jsonl)

The original publication tests also opened the native WebUI in headless Chromium for three seeded jobs. Each showed
the final row, “Computing timeline…” and an available cancellation control while SQL was still
running. The page kept the row when the job subsequently showed Success, Timeline failed, or
Cancelled. A test proxy supplied the submission ID and dataset metadata, and the real results
API served the streams. These were UI state checks using seeded database transitions. The
HTTP trials above exercised actual Spider submission and execution. The API also returned
successful legacy flat results without a hit marker and preserved its default wait-for-success
behavior. [Browser observations](tools/scripts/top-n-benchmark/results/browser-readiness.json) ·
[API compatibility checks](tools/scripts/top-n-benchmark/results/api-readiness.json)

### Restarting Spider storage with a blocked parent

We repeated the blocked-root test with adaptive batching. With its 50 hits published and a
count worker paused, Spider recorded root 1241 for CLP query 275 as
`BlockingOnChildren`. We stopped the CLP coordinator and the Spider storage, scheduler, and
worker processes, kept both databases and the API running, released the worker gate, and
restarted the services. The coordinator tried to reattach to the original root. Spider storage
reported that the job was missing from its cache and shut down. CLP marked the query failed,
and the API still served the original 50 hits.

After a second startup, a new control query succeeded. The old root was still
`BlockingOnChildren` at both the immediate and 15-second observations, by which time all its
children had succeeded. This reproduces the recovery problem at Spider `56de3d7c`. The separate
coordinator-only restart earlier in the experiment succeeded against a live Spider service.
[Adaptive restart evidence](tools/scripts/top-n-benchmark/results/adaptive-storage-restart.json) ·
[Original fixed-policy restart evidence](tools/scripts/top-n-benchmark/results/storage-restart.json)

## What the comparison supports

The adaptive policy brought table latency on HDFS errors back to the flat baseline while
preserving early publication. The query still scanned every archive and took longer than flat
to finish. For searches with early matches and overlapping bounds, trimming the ineligible
suffix can save additional scans. For searches with clustered matches just beyond the first
batch, widening can waste work. The pilot width of two and the fourfold fallback are the
settings tested here. The shared host’s one-minute load average ranged from 15.75 to 24.73
during the HTTP trials. The six paired runs describe a single active query with four workers.
Concurrent queries and other archive distributions may favor a different width. Keep tree planning opt-in while the
Spider storage recovery issue remains open.

## Reproducing the experiment

Use matching release builds of the CLP coordinator, API server and task package from this branch,
Spider at `56de3d7c`, and a packaged `clp-s` with its runtime libraries. The launcher describes
the required binary paths, credentials, local ports and four-worker configuration. Use disposable
MariaDB and MongoDB instances. To match the integrated run, start MongoDB 8.0.21 with
`--wiredTigerCacheSizeGB 1`. Create the two databases in MariaDB and grant the benchmark
accounts access. Run the following from the prototype branch with CLP's job-orchestration
Python environment active. Choose a fresh fixture directory as `work` and a separate fresh
`CLP_HOME`. [Service launcher and environment variables](tools/scripts/top-n-benchmark/service.sh)

```bash
bench="$PWD/tools/scripts/top-n-benchmark"
export TOPN_ARCHIVES="$work/archives"
bash "$bench/service.sh" configure
python -m clp_py_utils.create-db-tables --config "$CLP_HOME/clp.json" --storage-engine clp-s
python "$bench/fixtures.py" --work "$work" --clp-s "$TOPN_CLP_S" --config "$CLP_HOME/clp.json"
```

The controlled corpus can be regenerated locally. To include HDFS, pass its archive directory
and metadata JSON to the first fixture invocation using `--hdfs-archives` and `--hdfs-metadata`.
The script reuses an existing manifest. New compression runs assign new archive IDs, so generate
the exhaustive reference from the same fixture used in the HTTP run.

```bash
cases=(dense sparse tie empty late_dense)
python "$bench/run.py" --work "$work" --clp-s "$TOPN_CLP_S" \
  --uri mongodb://127.0.0.1:57281/topn_engine --plans flat fixed adaptive --cases "${cases[@]}" --out "$work/engine.jsonl"
python "$bench/verify_fixtures.py" --manifest "$work/manifest.json" \
  --engine "$work/engine.jsonl" --out "$work/oracle.json"
```

Start `bash "$bench/service.sh" spider` and `bash "$bench/service.sh" api` in separate terminals
with the same environment. The HTTP driver starts a coordinator for each plan and records a
warm-up and six timed repetitions per policy. Append `hdfs_all hdfs_error` to the cases array for a
worktree with HDFS fixtures. To run the hit-only comparison, use `--hit-only --cases dense sparse`
on both drivers with fresh output filenames and the matching hit-only engine reference.

```bash
python "$bench/http_benchmark.py" --config "$CLP_HOME/clp.json" \
  --api http://127.0.0.1:54763 --scans "$CLP_HOME/logs/scans.tsv" \
  --storage-config "$CLP_HOME/storage.json" --manifest "$work/manifest.json" \
  --plans flat fixed adaptive --repetitions 6 \
  --oracle "$work/engine.jsonl" --out "$work/http.jsonl" --cases "${cases[@]}" \
  --coordinator-command bash "$bench/service.sh" coordinator
```

The publication test driver uses the same launcher to hold an archive open and release, fail,
or retry it. Run it twice, adding `--hit-faults` and a fresh output path for the second run.

```bash
python "$bench/check_publication.py" --api http://127.0.0.1:54763 --stack "$CLP_HOME" \
  --manifest "$work/manifest.json" --out "$work/publication.jsonl" \
  --coordinator-command bash "$bench/service.sh" coordinator
```

The two-dataset edge case needs only `clp-s` and a disposable MongoDB database. The storage
restart check owns its CLP and Spider processes. Run it with a freshly configured and seeded
stack, with only MariaDB and MongoDB running. It records the persisted root and child states
and submits a fresh control query after the restart.

```bash
python "$bench/verify_timestamp_bounds.py" --clp-s "$TOPN_CLP_S" \
  --uri mongodb://127.0.0.1:57281/topn_edge
python "$bench/check_storage_restart.py" --manifest "$work/manifest.json" \
  --out "$work/storage-restart.json"
```
