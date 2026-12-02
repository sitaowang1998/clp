# Top-N search prototype report

On the 32-archive HDFS match-all query, the prototype delivered the complete top-50 table over
HTTP in **3.207 s** and the full query in **4.518 s**. Exhaustive search took **14.924 s** to
deliver the table and **14.957 s** to finish. Both produced the same ordered hit IDs and the same
2,900 timeline buckets. The selective HDFS error query showed the cost of an inconclusive cutoff. Both plans
searched all 32 archives for hits, and batching raised median table latency from
**2.355 s to 4.929 s**. These are warmed, single-host medians from three measured runs per plan.
The feature remains opt-in because a Spider storage restart failed an in-flight query in testing.

## What we built

The prototype runs a finite results-cache search through the CLP coordinator, Spider storage,
scheduler and workers, and the CLP TDL package. A combined request gets an independently
publishable hit table and a complete count-by-time histogram. The existing flat plan serves as
the control. Both plans use the same binaries, database schemas, archives, and query arguments.
The implementation is committed locally as `261f2956` on `early-termination/prototype`.
The timed release binaries were built from the worktree before final style and borrowing edits.
The [design](query-early-termination.md) explains the cutoff and the two output lifecycles.

## Benchmark setup

We tested two complementary datasets. The controlled corpus contains 24 single-file archives of
8,192 generated records each. One in eight records matches the dense query. Exactly one record
in the oldest archive matches the sparse query. Four archives share the newest timestamp so
that a top-1 query has to cross a batch boundary at a tie. A fourth query matches nothing.
The HDFS corpus is a stratified sample of 32 existing archives spanning the end timestamps of
658 available archives. It contains 28,678,263 events, 10,019,402,439 bytes uncompressed and
238,890,153 bytes compressed. Its match-all query asks for 50 rows, as does a text search that
matches 445 events. Both HDFS queries request one-minute buckets.

All tests ran on one shared Linux x86-64 host with an Intel Xeon E5-2630 v3. We used four worker
slots, an initial batch of two archives, MongoDB 8.0.21 and MariaDB 10.11.16. The archive
selection was seeded from a fixed manifest. The packaged `clp-s` searched the archives and wrote
hits and per-archive timeline buckets to MongoDB. The coordinator and workers used the resulting
data for cutoff and publication decisions. The SHA-256 of `clp-s` was
`2eae58ca4465f886a6ea45a113e2ea439026bb259500211d38c5c47cf1640aba`. The same binary ran for
both variants. Its package image identifies core revision `abdd40d9`.
We discarded one warm-up per case and variant and alternated
the order of the plans across repetitions.

## End-to-end results

The timed path begins before the HTTP submission. The client consumes the hit and timeline SSE
streams concurrently and records when each one ends. “Table” is the time to the **last** hit
(including a valid empty response). “Complete” includes both streams and confirmation of SQL
success. These measurements include coordinator polling at 20 ms, Spider child-job registration,
four execution managers, the MongoDB cutoff and publication, API polling at 10–20 ms, and result
delivery. A wrapper recorded each actual `clp-s` invocation before executing the same binary in
both plans. Table latency excludes browser rendering. [HTTP trials](tools/scripts/top-n-benchmark/results/http-combined.jsonl) ·
[Stack configuration](tools/scripts/top-n-benchmark/stack-config.json)

| Combined query | Hit scans, flat → batched | Flat table (s) | Batched table (s) | Flat complete (s) | Batched complete (s) |
| --- | ---: | ---: | ---: | ---: | ---: |
| HDFS, all events | 32 → 2 | 14.924 | 3.207 | 14.957 | 4.518 |
| HDFS, errors | 32 → 32 | 2.355 | 4.929 | 2.357 | 5.616 |
| Controlled, dense | 24 → 6 | 2.695 | 0.779 | 2.696 | 0.808 |
| Controlled, one old match | 24 → 24 | 0.700 | 0.879 | 0.701 | 1.012 |
| Controlled, tied timestamps | 24 → 6 | 1.137 | 0.689 | 1.139 | 0.784 |
| Controlled, zero matches | 24 → 24 | 0.520 | 0.721 | 0.527 | 0.815 |

In all 18 measured batched combined queries, the database still showed the CLP job running immediately after
the client finished reading the hit table. The 18 flat queries all completed before the table became
available. All 48 combined runs including warm-ups matched the exhaustive reference for
ordered hit IDs and every timeline bucket. Both plans counted all selected archives in every
combined run.

On HDFS, match-all filled its
table from the first two archives and avoided 30 hit searches. The error query reached the last
batch. Its added barriers and database reads delayed both outputs despite publishing the table
before the root finished. A finite limit alone is insufficient reason to expect a speedup.
The comparison measures splitting the two branches and enabling the cutoff together. It does
not attribute each millisecond of improvement to either change alone.

## Hit-only searches and timing variability

With the timeline omitted, the controlled dense query delivered its table in 0.426 s with
batching and 1.034 s with the flat plan. For the single old match, the same comparison was
0.616 s and 0.357 s. These hit-only jobs isolate the cost of searching extra batches. For a
combined job, the interval from completed table to completed query measures how much earlier
a user can read the answer. On HDFS match-all that interval was a median of 1.311 s with
batching. [Hit-only HTTP trials](tools/scripts/top-n-benchmark/results/http-hit-only.jsonl)

The host had 32 logical CPUs and other users. The HDFS match-all table arrived in 2.465–4.861 s
with batching and 14.249–23.743 s with the flat plan. For HDFS errors, the ranges were
3.559–5.469 s and 1.914–3.881 s respectively. Smaller workloads were noisier. Controlled
dense full-query times ranged from 0.740 to 7.390 s with batching and 0.556 to 3.410 s with
the flat plan. Three repetitions support comparing these workloads and counting the scans they
save. Choosing a production batch width needs a larger sample at representative concurrency.

## Archive-engine comparison

The first experiment isolates archive work from Spider execution. A Python driver schedules
real `clp-s` child processes into a four-slot pool, writes to an isolated MongoDB collection per
run, and reads the sorted rows and merged buckets back. For the batched combined run it allows
up to two timeline tasks while hits are pending. The integrated Spider scheduler makes its own
dispatch decisions. “Table” here measures the local
driver’s time to retrieve the final rows, and “complete” includes its timeline read. Each value
is the median of three measured runs per plan, in seconds. [Per-run results](tools/scripts/top-n-benchmark/results/engine.jsonl)

| Combined query | Hit archives, flat → batched | Flat table | Batched table | Flat complete | Batched complete |
| --- | ---: | ---: | ---: | ---: | ---: |
| HDFS, all events | 32 → 2 | 13.877 | 0.719 | 13.877 | 2.510 |
| HDFS, errors | 32 → 32 | 1.724 | 1.229 | 1.724 | 1.645 |
| Controlled, dense | 24 → 6 | 0.371 | 0.105 | 0.372 | 0.212 |
| Controlled, one old match | 24 → 24 | 0.243 | 0.175 | 0.243 | 0.269 |
| Controlled, tied timestamps | 24 → 6 | 0.347 | 0.097 | 0.347 | 0.217 |
| Controlled, zero matches | 24 → 24 | 0.183 | 0.177 | 0.183 | 0.251 |

The HDFS match-all query avoided 30 hit scans and performed all 32 timeline scans. The table
was final long before the histogram. In the sparse controlled query, batching delayed overall
completion because it introduced decisions without eliminating a scan. Removing the timeline
exposes that cost. Hit-only elapsed time went from 0.134 to 0.181 seconds on the
sparse query. On the dense hit-only query it fell from 0.267 to 0.100 seconds. The HDFS error
search shows why archive bounds and the distribution of matches both matter. Even 445 matches for a top-50
query can be spread across enough archives to make early batches inconclusive.

The engine driver recorded the time spent reading the cutoff. HDFS match-all needed one check
(1.38 ms median per query). HDFS errors needed three (4.63 ms median in total). These are
local MongoDB read timings. Spider child registration, task startup and the integrated worker’s
index creation are included only in the end-to-end comparison.

## Correctness and recovery

We compared ordered pairs of timestamp and event identity and the complete ordered sequence
of bucket timestamps and counts. For the controlled data we derived the expected values from
the input generator. For HDFS we also checked both histograms against the original ingestion
summaries for the selected archives. The exhaustive engine supplied the HDFS hit reference.
The equality case matters here. Four controlled archives can supply the same newest timestamp.
The first two can fill a top-1 request, but only after opening the next batch did the worker
have enough information to return the same winning ID as exhaustive search.
[Archive manifest](tools/scripts/top-n-benchmark/results/fixtures.json) ·
[Independent reference values](tools/scripts/top-n-benchmark/results/oracle.json)

A separate two-dataset fixture checked a historical archive with a missing timestamp. After
searching the first dataset, the two candidate timestamps were 7,000 and −5,000 ms. The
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
[Publication and recovery trials](tools/scripts/top-n-benchmark/results/publication.jsonl)

A different fault injected a worker error immediately after one archive command successfully wrote its hits.
Spider ran that archive twice. The final table and all 24 timeline buckets still matched the
reference. When the hit task exhausted its retries or the user cancelled before publication,
the early-hit endpoint returned HTTP 500. Together these tests exercise both sides of the point
at which CLP promises a final table. [Hit retry and cancellation trials](tools/scripts/top-n-benchmark/results/hit-faults.jsonl)

We separately opened the native WebUI in headless Chromium for three seeded jobs. Each showed
the final row, “Computing timeline…” and an available cancellation control while SQL was still
running. The page kept the row when the job subsequently showed Success, Timeline failed, or
Cancelled. A test proxy supplied the submission ID and dataset metadata, and the real results
API served the streams. These were UI state checks using seeded database transitions. The
HTTP trials above exercised actual Spider submission and execution. The API also returned
successful legacy flat results without a hit marker and preserved its default wait-for-success
behavior. [Browser observations](tools/scripts/top-n-benchmark/results/browser-readiness.json) ·
[API compatibility checks](tools/scripts/top-n-benchmark/results/api-readiness.json)

### Restarting Spider storage with a blocked parent

With the 50 hits published and a count worker paused, Spider recorded the root as
`BlockingOnChildren`. We stopped the CLP coordinator and the Spider storage, scheduler, and
worker processes, kept both databases and the API running, released the worker gate, and
restarted the services. The coordinator tried to reattach to the original root. Spider storage
reported that the job was missing from its cache and shut down. CLP marked the query failed,
and the API still served the original 50 hits.

After a second startup, a new control query succeeded. The old root was still
`BlockingOnChildren` at both the immediate and 15-second observations, by which time all its
children had succeeded. This reproduces the recovery problem at Spider `56de3d7c`. The separate
coordinator-only restart earlier in the experiment succeeded against a live Spider service.
[Persisted states and storage errors](tools/scripts/top-n-benchmark/results/storage-restart.json)

## Deployment implications

The prototype demonstrates a user-visible gain when recent archives contain enough matches,
and independent hit publication works even when the count branch fails. The selective HDFS
query illustrates the trade-off in enabling batching broadly. Keep the coordinator flag
opt-in while evaluating first-batch size and scheduler behavior with concurrent queries. The storage
restart failure blocks default enablement. A rollout also requires testing the Spider database
upgrade on an existing installation.

The full release-mode Rust suite passed all 322 tests with LocalStack. The native WebUI passed
its 10 client tests, JavaScript lint and production build. Rust lint, YAML and Helm chart checks
passed. The new benchmark scripts passed Ruff. The repository Python lint task also completed,
with pre-existing findings in components for which the task tolerates errors.

## Reproducing the experiment

Use matching release builds of the CLP coordinator, API server and task package from this branch,
Spider at `56de3d7c`, and a packaged `clp-s` with its runtime libraries. The launcher describes
the required binary paths, credentials, local ports and four-worker configuration. Use disposable
MariaDB and MongoDB instances. Create the two databases in MariaDB and grant the benchmark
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
cases=(dense sparse tie empty)
python "$bench/run.py" --work "$work" --clp-s "$TOPN_CLP_S" \
  --uri mongodb://127.0.0.1:57281/topn_engine --cases "${cases[@]}" --out "$work/engine.jsonl"
python "$bench/verify_fixtures.py" --manifest "$work/manifest.json" \
  --engine "$work/engine.jsonl" --out "$work/oracle.json"
```

Start `bash "$bench/service.sh" spider` and `bash "$bench/service.sh" api` in separate terminals
with the same environment. The HTTP driver starts a coordinator for each plan and records a
warm-up and three timed repetitions. Append `hdfs_all hdfs_error` to the cases array for a
worktree with HDFS fixtures. To run the hit-only comparison, use `--hit-only --cases dense sparse`
on both drivers with fresh output filenames and the matching hit-only engine reference.

```bash
python "$bench/http_benchmark.py" --config "$CLP_HOME/clp.json" \
  --api http://127.0.0.1:54763 --scans "$CLP_HOME/logs/scans.tsv" \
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
