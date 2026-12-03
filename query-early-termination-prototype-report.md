# Early termination for top-N search — prototype report

We measured finite top-N searches on CLP `91eb91cb` with Spider PR #612 at `e8bbfbe5`.
Across all 84 timed combined queries using a job tree, the client received the final hit
table while the query was still running. On HDFS match-all, adaptive batching searched two
of 32 archives for hits and delivered the top 50 in a median of 2.244 s. The timeline still
counted all 32. [Design](query-early-termination.md) · [Spider PR #612](https://github.com/y-scope/spider/pull/612)

## How a hit batch finishes

Each archive task writes its candidates to MongoDB. The batch's cutoff task takes the
remaining search state as a graph input and lists the archive tasks in Spider's
`wait_for`. Once all those tasks succeed, the cutoff can decide whether to submit
another batch. This ordering matters when an archive writes candidates and then retries.

```mermaid
flowchart TD
    subgraph batch["Hit batch with unopened archives"]
        searches["Archive search tasks"]
        cutoff["finish_hit_batch"]
        searches -->|Every archive task succeeds| cutoff
    end
    cutoff -->|Eligible archives remain| next["Submit next hit batch as a child"]
    cutoff -->|No eligible archives remain| done["Hit subtree completes"]
    next -->|Child subtree succeeds| done
    done -->|Combined query| publish("publish_hits")
```

## Detailed changelist

- **Shared graph builder.** After inserting the archive tasks, the builder uses their task
  indices for the finish task's `wait_for`. A combined query's first batch always includes
  the dependent task so `publish_hits` receives the query ID. A later batch with no remaining
  archives has only search tasks. [Hit graph](components/clp-rust-libs/clp-rust-utils/src/task_io/top_n.rs)
- **Worker package.** `finish_hit_batch` reads persisted hits from the MongoDB primary, applies
  the selected policy, submits a child if necessary and returns the CLP query ID. With an empty
  suffix it returns the ID immediately. `publish_hits` uses it to mark the table ready while the
  SQL job is running. [Worker tasks](components/clp-tdl-package/src/task/query/top_n.rs)
- **Coordinator.** The planner orders archives across datasets by timestamp upper bound and freezes
  the selection in the task input. Each continuation adds one tree level. The depth budget allows
  eight hit batches for combined queries and nine for hit-only queries. [Planner](components/query-coordinator/src/job_handle/query/plan.rs)
- **Results API and WebUI.** The API accepts `early_hits=true` on finite combined queries.
  The native search page uses separate hit and timeline streams so the user can read and export
  the table while waiting for the histogram. [API readiness](components/api-server/src/client/query/job.rs) ·
  [Native search state](components/webui/packages/client/src/pages/SearchPage/SearchState/index.tsx)
- **Runtime.** CLP's Rust dependencies and the Compose and Helm image references select
  the same Spider revision. The worker image builds on the matching Spider worker.
  [Dependency pin](Cargo.toml) · [Worker image](tools/docker-images/clp-spider-worker/Dockerfile)
- **Benchmark.** The engine driver uses the planner’s batch depth budgets. The worker wrapper
  can hold an archive after a successful core write. The dependency check uses this boundary to
  exercise release, retry and failure through the live API and inspect the persisted graph.
  [Engine driver](tools/scripts/top-n-benchmark/run.py) · [Dependency check](tools/scripts/top-n-benchmark/check_cutoff_dependency.py)

## Does the cutoff wait for the last archive?

We ran a combined top-50 query against the 24-archive controlled fixture and held one of
the two pilot archive tasks after `clp-s` returned successfully. At that point MongoDB
already contained 50 candidates from each archive. This is the point at which an eager
cutoff could make a plausible decision while one of its predecessors can still fail.

The persisted batch graph named archive tasks 0 and 1 in the cutoff's `wait_for`. During
each hold, CLP still reported the query running. MongoDB had neither the index the cutoff
creates on its first read nor the hit-publication marker. Spider had registered only the
pilot hit batch. We observed the following outcomes after letting the worker proceed.

| Action after the core write | What Spider and the client observed |
| --- | --- |
| Release the archive | The next hit batch was a direct child of the pilot. The API delivered the reference 50 hits and all 24 timeline buckets (24,576 matches). |
| Fail the first attempt, hold the retry after its write, then release it | The retry still showed exactly 100 stored candidates and the same pending work. After release the query produced the same hits and timeline. |
| Fail both attempts | The query failed. Its 100 stored candidates remained unpublished, the cutoff index was absent, and Spider registered no successor. The early-hits endpoint returned HTTP 500. |

The check reads the persisted task definitions and job parent IDs, the query's SQL status,
and the MongoDB collection. The attempt count comes from the worker wrapper. [Fault-injection records](tools/scripts/top-n-benchmark/results/control-dependency-faults.jsonl)

Holding a timeline archive instead exercised the other side of the publication boundary.
The client received the final hit stream while SQL was running in all five cases, including
an empty result. Releasing the count task or restarting only the coordinator allowed the
timeline to finish. Failing the count task or cancelling the query caused the timeline
request to return HTTP 500. In both cases the client could still reread the identical
published hits. Three further hit-side checks covered retry success, retry exhaustion
and cancellation before publication. [Publication records](tools/scripts/top-n-benchmark/results/control-dependency-publication.jsonl) ·
[Hit-side fault records](tools/scripts/top-n-benchmark/results/control-dependency-hit-faults.jsonl)

## Query performance on the control-dependency build

The controlled corpus contained 24 archives of 8,192 records each. The HDFS fixture selected 32
archives across the end-time range of an existing set of 658. Those 32 contained 28,678,263
events occupying 10,019,402,439 uncompressed bytes and 238,890,153 compressed bytes. Both
drivers searched the same archives. Every combined query requested 60,000 ms buckets.
[Fixture manifest](tools/scripts/top-n-benchmark/results/fixtures.json) · [Workload definitions](tools/scripts/top-n-benchmark/run.py)

| Case | KQL | N | Matching events | Occupied buckets |
| --- | --- | ---: | ---: | ---: |
| HDFS errors | `message:"* ERROR *"` | 50 | 445 | 144 |
| HDFS match-all | `*` | 50 | 28,678,263 | 2,900 |
| Frequent error | `severity:"error"` | 50 | 24,576 | 24 |
| Fifth archive | `message:"event from worker 19, request *"` | 50 | 8,192 | 1 |
| One old match | `rare:true` | 50 | 1 | 1 |
| Timestamp tie | `boundary:true` | 1 | 24 | 21 |
| No matches | `severity:"absent"` | 10 | 0 | 0 |

Flat dispatch searches every selected archive. Fixed doubling and adaptive batching use the
same job tree and cutoff dependency. One client submitted one query at a time to four
Spider workers. Both tree plans started with two archives. Each policy and case had one
warm-up and six measured HTTP submissions, with policy order rotated between rounds.
The separate engine run used one warm-up and one measured trial and overlapped a Rust
build. Its 54 trials provide a correctness and batch-selection check. Controlled hits and histograms matched input-derived digests. HDFS hits matched an exhaustive
scan, and HDFS bucket totals matched the ingestion summaries. [Combined engine trials](tools/scripts/top-n-benchmark/results/control-dependency-engine-combined.jsonl) ·
[Hit-only engine trials](tools/scripts/top-n-benchmark/results/control-dependency-engine-hit-only.jsonl)

Each cell gives median **table / complete** time in seconds across six measured requests.
Table time ends when the client has received every hit. Complete time includes timeline EOF
when requested and confirmation of SQL success. [Combined HTTP trials](tools/scripts/top-n-benchmark/results/control-dependency-http-combined.jsonl) ·
[Hit-only HTTP trials](tools/scripts/top-n-benchmark/results/control-dependency-http-hit-only.jsonl) ·
[Environment and binary hashes](tools/scripts/top-n-benchmark/results/control-dependency-environment.json)

| Query | Flat (s) | Fixed (s) | Adaptive (s) |
| --- | ---: | ---: | ---: |
| HDFS errors | 1.710 / 1.711 | 1.952 / 2.000 | 1.777 / 1.829 |
| HDFS match-all | 13.102 / 13.117 | 2.201 / 2.702 | 2.244 / 2.787 |
| Frequent error | 0.524 / 0.526 | 0.432 / 0.482 | 0.418 / 0.475 |
| Fifth archive | 0.423 / 0.424 | 0.352 / 0.405 | 0.350 / 0.383 |
| One old match | 0.391 / 0.398 | 0.511 / 0.543 | 0.486 / 0.543 |
| Timestamp tie | 0.517 / 0.519 | 0.426 / 0.470 | 0.405 / 0.437 |
| No matches | 0.377 / 0.384 | 0.487 / 0.558 | 0.476 / 0.537 |
| Frequent error, hit-only | 0.344 / 0.345 | 0.266 / 0.267 | 0.263 / 0.264 |
| One old match, hit-only | 0.220 / 0.221 | 0.373 / 0.375 | 0.331 / 0.333 |

All 189 requests in the timing table, including warm-ups, matched the reference. The 147
combined requests checked both hits and histogram buckets. The 42 hit-only requests checked
the ordered hits and recorded zero count scans.
In all 84 measured tree queries the client had the complete table while SQL still reported
the query running. All 42 measured flat queries had already succeeded at table EOF. The
largest reduction in table latency came on HDFS match-all, where each tree searched only
two archives for hits while the timeline covered all 32. In the adaptive runs, table EOF
preceded timeline EOF by a median of 0.548 s on match-all and 0.052 s on HDFS errors.
On the single-old-match and empty queries every archive needed a hit search, and flat
dispatch delivered the table first.

The first hit-only timing series crossed a MongoDB outage after 26 completed requests.
Docker reported exit code 139 with no OOM event. Job 177 succeeded after a replacement
cache started on the same port, taking 69.68 s. We excluded that entire hit-only series
and reran all 42 requests against the fresh cache for the table above.
The combined-query measurements had already finished. The failed container was
auto-removed, so its diagnostic log was unavailable.

### Batch decisions

On HDFS errors, the two-archive pilot returned five hits for a top-50 request. Adaptive
batching opened 18 more archives to cover the 45-hit deficit at that rate. Those archives
added seven hits, and the third batch searched the remaining 12. Fixed doubling searched
batches of 2, 4, 8 and 16. By then the Nth timestamp was newer than both unopened archives,
so fixed searched 30 of 32 archives. Both policies counted all 32 for the timeline.

The fifth-archive workload shows the cost of a pilot with zero hits. Adaptive opened eight
more archives, and fixed opened four. Both found the same top 50 in the second batch.
Across the six timed requests per policy their median table times were 0.350 s and 0.352 s,
respectively. [Batch widths and observed yields](tools/scripts/top-n-benchmark/results/control-dependency-engine-combined.jsonl)

## Storage restart with an active child

We held a timeline archive until the hit commit had published the top 50. We then stopped
the coordinator and Spider services, kept MariaDB, MongoDB and the API running, released the
hold and started Spider against the same database. On `e8bbfbe5`, storage failed during
startup. It found the persisted timeline child and rejected recovery of a child job before
the coordinator could reattach.
After the failed startup, CLP query 243 still reported running. Spider root 717 was
`BlockingOnChildren`, its hit branch had succeeded, and timeline child 719 remained
`Running`. The API returned all 50 published hits unchanged. Storage never became ready
to accept a new control query. This is the rollout blocker for enabling the tree planner by
default. [Restart record](tools/scripts/top-n-benchmark/results/control-dependency-storage-restart.json) ·
[Spider recovery implementation](https://github.com/y-scope/spider/blob/e8bbfbe5/components/spider-storage/src/state/runtime.rs)

## Running matching services

Use the same Spider commit for the scheduler, storage, execution managers, executors and CLP's
Rust dependencies. The benchmark launcher accepts local release binaries through `SPIDER_BIN`
and `CLP_BIN`. We used that binary deployment for the live runs. The Rust workspace passed
all 329 tests and its lint task. We checked the Compose and Helm image resolution and ran
the YAML and Helm linters. To deploy with containers, check out Spider at
`e8bbfbe519ed523a89fa4dece824e5cb1f330aa2` with its submodules and build the three
Spider images from that repository root.

```bash
for service in scheduler storage worker; do
  docker build --target "$service" -f tools/docker/Dockerfile \
    -t "localhost/spider/$service:pr612-e8bbfbe" .
done
```

From the CLP prototype checkout, build the package and CLP worker. The latter layers the
new task package on the matching local Spider worker image.

```bash
task docker-images:package docker-images:spider-worker
for image in clp-package clp-spider-worker; do
  docker tag "$(cat "build/$image-image.id")" "localhost/clp/$image:pr612-e8bbfbe"
done
```

For a Compose deployment, select `localhost/clp/clp-package:pr612-e8bbfbe` as the CLP package
image and use `SPIDER_PULL_POLICY=missing` with locally built images. For Helm, preload the
four runtime images (CLP package, CLP worker, Spider storage and scheduler) on the cluster
nodes, or publish them in an accessible registry and override the repositories in
`image.clpPackage` and `spider.image`. [Compose configuration](tools/deployment/package/compose.clp-spider.yaml) ·
[Helm values](tools/deployment/package-helm/values.yaml)

## Appendix. Reproducing the runs

Use the benchmark drivers from this branch and matching release builds of CLP `91eb91cb`
and Spider `e8bbfbe5`. The launcher needs the CLP coordinator, API server and task package,
and a packaged `clp-s` with its runtime libraries. The runs used disposable instances of
MongoDB 8.0.32 with `--wiredTigerCacheSizeGB 1` and MariaDB 10.11.16. Create the CLP and
Spider databases in MariaDB and grant the benchmark accounts access. Run the following from the prototype branch with CLP's job-orchestration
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
the exhaustive reference from the same fixture used in the HTTP run. For the seven-case run,
include `hdfs_all hdfs_error` in the cases array below before starting either driver. Pass
`--hdfs-ingest <ingestion-summary-directory>` to the verifier to check the two HDFS histograms
independently.

```bash
cases=(dense sparse tie empty late_dense)
python "$bench/run.py" --work "$work" --clp-s "$TOPN_CLP_S" \
  --uri mongodb://127.0.0.1:57281/topn_engine --plans flat fixed adaptive --repetitions 1 --cases "${cases[@]}" --out "$work/engine.jsonl"
python "$bench/verify_fixtures.py" --manifest "$work/manifest.json" \
  --engine "$work/engine.jsonl" --out "$work/oracle.json"
```

Start `bash "$bench/service.sh" spider` and `bash "$bench/service.sh" api` in separate terminals
with the same environment. The HTTP driver starts a coordinator for each plan and records a
warm-up and six timed repetitions per policy. To run the hit-only comparison, use `--hit-only --cases dense sparse`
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

On the PR #612 build, run the dependency check against the same services. It uses the dense
reference produced by the fixture verifier and needs exclusive use of the worker fault controls.

```bash
python "$bench/check_cutoff_dependency.py" --api http://127.0.0.1:54763 --stack "$CLP_HOME" \
  --manifest "$work/manifest.json" --oracle "$work/oracle.json" --out "$work/dependency.jsonl" \
  --coordinator-command bash "$bench/service.sh" coordinator
```

The two-dataset edge case needs only `clp-s` and a disposable MongoDB database. The storage
restart check owns its CLP and Spider processes. Run it with a freshly configured and seeded
stack, with only MariaDB and MongoDB running. It records the persisted root and child states.
If Spider restarts, the driver submits a fresh control query. If storage rejects child
recovery at startup, the driver records the error and rereads the already-published hits.

```bash
python "$bench/verify_timestamp_bounds.py" --clp-s "$TOPN_CLP_S" \
  --uri mongodb://127.0.0.1:57281/topn_edge
python "$bench/check_storage_restart.py" --manifest "$work/manifest.json" \
  --out "$work/storage-restart.json"
```
