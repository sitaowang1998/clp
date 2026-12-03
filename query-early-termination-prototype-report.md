# Early termination for top-N search — prototype report

**Revision.** CLP `91eb91cb` integrates Spider PR #612 at
`e8bbfbe519ed523a89fa4dece824e5cb1f330aa2`. The original three-policy benchmark below
used CLP `5ea03d00` with drivers and records through `056a137e`, and Spider `56de3d7c`.
Both implementations are on `early-termination/prototype`, based on CLP `90b89523`.
[Design](query-early-termination.md) · [Spider PR #612](https://github.com/y-scope/spider/pull/612)

## Control-flow dependency prototype

The first prototype needed two regular tasks and an extra child job to make one batch decision.
`after_batch` prepared a cutoff child, Spider waited for the batch to succeed, and that child
ran `check_cutoff`. With PR #612, each new hit batch can attach one `finish_hit_batch` task
to every archive search through `TaskDescriptor::wait_for`. Its graph input is the serialized
continuation. The archive tasks return no Spider outputs. The task becomes runnable only after
the last search succeeds, including any retry. It then reads the persisted hit candidates
when necessary and can submit the next batch directly.

```mermaid
flowchart TD
    subgraph earlier["Original continuation · Spider 56de3d7c"]
        oldHits["Archive searches"]
        helper["after_batch<br/>Prepares cutoff child"]
        done{{"Batch succeeds"}}
        oldCheck["Child job: check_cutoff"]
        oldNext["Next hit batch"]
        oldHits --> done
        helper --> done
        done -->|Register child| oldCheck
        oldCheck -->|More work| oldNext
    end
    subgraph direct["Direct continuation · Spider e8bbfbe5"]
        searches["Hit tasks in current batch"]
        finish["finish_hit_batch in same job"]
        newNext["Next hit batch"]
        searches -->|wait_for all archive tasks| finish
        finish -->|More work| newNext
    end
```

### Changelist for PR #612 integration

- **Shared graph builder.** After inserting the archive tasks, the builder uses their task
  indices for the finish task's `wait_for`. A combined query's first batch always includes
  the dependent task so `publish_hits` receives the query ID. A later batch with no remaining
  archives has only search tasks. [Hit graph](components/clp-rust-libs/clp-rust-utils/src/task_io/top_n.rs)
- **Worker package.** The new regular task returns the query ID, including when the suffix is
  empty. The original `after_batch` and `check_cutoff` entry points remain registered with
  their original output contracts for existing graphs. The new and old cutoff entry points
  share the MongoDB read, pruning and next-batch submission. [Task implementations](components/clp-tdl-package/src/task/query/top_n.rs)
- **Coordinator.** A continuation adds one tree level. The initial depth budget changes from
  four to eight hit batches for combined queries and from five to nine for hit-only queries.
  A resumed continuation keeps its persisted budget. Ordinary tasks retain empty control
  dependency lists. [Planner](components/query-coordinator/src/job_handle/query/plan.rs)
- **Runtime.** CLP's Rust dependencies and the Compose and Helm image references select
  the same Spider revision. The worker image builds on the matching Spider worker.
  [Dependency pin](Cargo.toml) · [Worker image](tools/docker-images/clp-spider-worker/Dockerfile)
- **Benchmark.** The engine driver uses the new batch depth budgets. The worker wrapper
  can now hold an archive after a successful core write. A new check uses this boundary to
  exercise release, retry and failure through the live API and inspect the persisted graph.
  [Engine driver](tools/scripts/top-n-benchmark/run.py) · [Dependency check](tools/scripts/top-n-benchmark/check_cutoff_dependency.py)

### Does the cutoff wait for the last archive?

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

### Query performance on the control-dependency build

We reran the flat, fixed and adaptive plans with the same archive IDs and packaged
`clp-s` as the original experiment. One client submitted one query at a time to four
Spider workers. Both tree plans started with two archives. Each policy and case had one
warm-up and six measured HTTP submissions, with policy order rotated between rounds.
The separate engine run used one warm-up and one measured trial and overlapped a Rust
build. Its 54 trials provide a correctness and batch-selection check. The input-derived
fixture digests and exhaustive HDFS hits agreed with the original references. [Combined engine trials](tools/scripts/top-n-benchmark/results/control-dependency-engine-combined.jsonl) ·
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

The larger depth budget changed the work for fixed doubling on HDFS errors. Previously,
after batches of 2, 4 and 8, fixed had to open all 18 remaining archives in its final
batch. Now it can open 16 and evaluate the cutoff again. The last two archives are too
old, so the query searches 30 of 32. Adaptive still opens batches of 2, 18 and 12.
Both plans count all 32 archives for the timeline. The within-run timings compare batching
policies. Measuring the cost of the helper job itself would require running both graph
shapes with the same depth budget, Spider revision and MongoDB patch version.

The first hit-only timing series crossed a MongoDB outage after 26 completed requests.
Docker reported exit code 139 with no OOM event. Job 177 succeeded after a replacement
cache started on the same port, taking 69.68 s. We excluded that entire hit-only series
and reran all 42 requests against the fresh cache for the table above.
The combined-query measurements had already finished. The original container was
auto-removed, so its diagnostic log was unavailable.

### Storage restart with an active child

We held a timeline archive until the hit commit had published the top 50. We then stopped
the coordinator and Spider services, kept MariaDB, MongoDB and the API running, released the
hold and started Spider against the same database. On `e8bbfbe5`, storage failed during
startup. It found the persisted timeline child and rejected recovery of a child job before
the coordinator could reattach. The earlier Spider revision failed later, during reattachment.
After the failed startup, CLP query 243 still reported running. Spider root 717 was
`BlockingOnChildren`, its hit branch had succeeded, and timeline child 719 remained
`Running`. The API returned all 50 published hits unchanged. Storage never became ready
to accept a new control query. This is the rollout blocker for enabling the tree planner by
default. [Restart record](tools/scripts/top-n-benchmark/results/control-dependency-storage-restart.json) ·
[Spider recovery implementation](https://github.com/y-scope/spider/blob/e8bbfbe5/components/spider-storage/src/state/runtime.rs)

### Running matching services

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

## Original prototype measurements

On the 32-archive HDFS error query, adaptive batching delivered the complete top-50 table in
**1.789 s** median, against **1.942 s** for fixed doubling and **1.790 s** for flat search.
Both tree plans searched all 32 archives. Adaptive removed one batch boundary. The full adaptive
query took **1.838 s**, including the exhaustive timeline, against **1.793 s** flat.

The hit and timeline outputs matched the reference in all **189 HTTP requests**, including
warm-ups and hit-only requests. For both tree policies, all **42 of 42** measured combined
requests delivered the complete table while SQL still reported the query running. The adverse
case was a cluster of matches in the fifth archive. Adaptive opened ten archives against six
for fixed and delivered the table later in all six pairs.

**Original recovery result (Spider `56de3d7c`).** Restarting the coordinator alone recovered the running query. Restarting Spider
storage with a parent blocked on its children caused storage to shut down during reattachment.
CLP marked that query failed. Its 50 already published hits remained readable.

### 1. Detailed changelist

The original diff from `90b89523` to the measured revision `056a137e` covers **70 files,
+4,760/−206**, excluding the two root Markdown documents. Of these, 30 files belong to the
benchmark harness and its saved evidence. The file and line counts below use that same range.

#### Query coordinator · 5 files, +91/−53

- `query/plan.rs` adds the finite results-cache plan. It reuses the existing archive selector,
  copies each entry's dataset, UUID and execution policy, clamps the timestamp bound at zero,
  and orders archives across datasets. It applies the first-width, policy, archive-count
  and serialized-size checks before submitting a tree. Empty selections, flat fallbacks,
  one-batch hit-only queries and one-batch combined queries have distinct planner paths.
  An invalid policy for a tree candidate returns `InvalidConfiguration`. [Planner](components/query-coordinator/src/job_handle/query/plan.rs)
- `JobPlan` now carries `num_tasks`. The lifecycle writes this value on submission. A tree
  reports the number of selected archives even when its root has only one regular task.
  The flat graph builder calls the same `append_archive_tasks` as the tree to preserve
  positional inputs, policy and payload sharing for existing callers.
  [Job lifecycle](components/query-coordinator/src/job_handle/lifecycle.rs) · [Flat graph builder](components/query-coordinator/src/job_handle/query/task_graph.rs)

#### Shared Rust query types and graph construction · 4 files, +504/−0

- `clp-rust-utils` adds the `spider-core` dependency and the `task_io::top_n` module.
  `SearchArchive` freezes each selected input. `TopNSearch` serializes the query and remaining
  selection so a worker can build the next graph from its task input. `root_graph`,
  `hit_graph`, `cutoff_graph` and `timeline_graph` construct the four shapes used by the
  planner and worker. The archive-task builder shares job, query and output payloads and
  interns each dataset input. [Graph and task inputs](components/clp-rust-libs/clp-rust-utils/src/task_io/top_n.rs)
- The adaptive revision adds `HitProgress` and a trailing optional `previous_hit_count`.
  `adapt_batch` estimates width from the last batch's distinct hit yield while under N
  and truncates the ineligible suffix once full. The final depth consumes every remaining
  eligible archive. A missing field in previously serialized input decodes as fixed doubling.
  The module tests cover the old input layout, rounding, empty batches, ties, depth exhaustion
  and the timeline child retaining the full selection.
- `job_config` defines the string ID `__clp_hits_ready` and the shared MongoDB
  `search_document_filter`. Both the cutoff worker and results API use the same definition
  of a hit, including the BSON type of its event index. [Marker and event filter](components/clp-rust-libs/clp-rust-utils/src/job_config/mod.rs)

#### CLP worker task package · 7 files, +398/−99

- The package registers five Spider functions. `query::start_search` submits the hit and
  timeline children. `query::after_batch` prepares the cutoff child and returns the CLP query
  ID. `query::check_cutoff` reads the index on the primary and chooses the next submission.
  `query::publish_hits` upserts the marker under the running SQL job's row lock.
  `query::count_timeline` executes the archive's count-only command.
  [Package registration](components/clp-tdl-package/src/lib.rs) · [Control tasks](components/clp-tdl-package/src/task/query/top_n.rs)
- `search.rs` factors out the timeline command used in flat combined search and exposes it
  to the standalone count task. It resolves the archive using its dataset and storage config,
  carries the original query and time filters, and passes the bucket width without the hit
  limit. Tests exercise filesystem and S3 command construction, including authentication and
  a large bucket width. The existing root timeline commit performs the final merge.
  [Archive commands and tests](components/clp-tdl-package/src/task/query/search.rs)
- The Spider update changes how a TDL task accesses its context. A small `TaskIdentity`
  copies job, task and instance IDs for search and compression helpers. Compression uses
  those IDs for staging paths and logging. Compression commit, JSON extraction and timeline
  commit use the new context accessors. Their unit fixtures can supply the identity directly.
  [Task identity](components/clp-tdl-package/src/task/mod.rs) · [Compression caller](components/clp-tdl-package/src/task/compression/mod.rs)

#### Rust API server · 4 files, +86/−22

- The results route accepts optional `early_hits`, default false. The results client loads
  the stored output configuration and uses early polling only for a finite results-cache
  job with an aggregation. An opt-in read uses the primary with local read concern and
  applies the shared event filter. Whole-document, message-only, sorted and unsorted reads
  retain their existing response formats. [Route](components/api-server/src/routes/mod.rs) · [Results client](components/api-server/src/client/query/results.rs)
- `wait_for_published_hits` reuses the configured polling backoff. SQL success releases
  readers of older or flat jobs. A hit marker releases readers even after a later failure
  or cancellation. When neither exists the SQL outcome determines whether to keep waiting
  or return an error. The timeline still has its own success and commit checks.
  [Job polling](components/api-server/src/client/query/job.rs)

#### WebUI and API schemas · 14 files, +143/−16

- The OpenAPI documents and generated TypeScript schema add `early_hits`. The API-client
  hook adds `earlyHits` and defaults it to false. Native table search opts in. The SSE hook
  suppresses the final completion callback after abort so a disconnected stream cannot signal
  success. [API schema](docs/src/_static/generated/api-server-openapi.json) · [Results hook](components/webui/packages/api-client/src/useQueryResults.ts) · [Stream completion](components/webui/packages/api-client/src/useQueryResultStream.ts)
- The table and timeline hooks report their own EOFs. The store records `hitsComplete` and
  `timelineComplete` for the active job and reaches `DONE` when both complete. It checks
  the job ID on callbacks. The table can be exported while the timeline runs, cancellation
  remains available, and the UI distinguishes “Computing timeline…”, “Timeline failed”
  and “Cancelled”. Cancellation is recorded after the request succeeds for the current job.
  Store tests cover either completion order, stale job IDs and terminal outcomes.
  [Search state](components/webui/packages/client/src/pages/SearchPage/SearchState/index.tsx) ·
  [State tests](components/webui/packages/client/src/pages/SearchPage/SearchState/index.test.ts)

#### Spider dependencies and deployment · 6 files, +19/−16

The workspace pins `spider-client`, `spider-core` and `spider-tdl` to `56de3d7c`, up from
`278d06f8`, and updates the lockfile. The Compose and Helm scheduler/storage image defaults
and the CLP worker's base image move to the corresponding `sha-56de3d7` tag. The Helm chart
advances from `0.4.1-dev.29` to `0.4.1-dev.30`. The benchmark ran local binaries from that
revision. [Workspace dependencies](Cargo.toml) · [Compose defaults](tools/deployment/package/compose.clp-spider.yaml) ·
[Helm values](tools/deployment/package-helm/values.yaml) · [Worker image](tools/docker-images/clp-spider-worker/Dockerfile)

#### Benchmark harness and records · 30 files, +3,519/−0

- `fixtures.py` builds the controlled corpus and registers the HDFS sample. `run.py`
  compares the three policies with real `clp-s` and MongoDB. `verify_fixtures.py` checks
  the engine output against input-derived references. `verify_timestamp_bounds.py`
  constructs the two-dataset counterexample using real archives.
  [Fixture builder](tools/scripts/top-n-benchmark/fixtures.py) · [Engine driver](tools/scripts/top-n-benchmark/run.py) ·
  [Bound check](tools/scripts/top-n-benchmark/verify_timestamp_bounds.py)
- `service.sh` and `stack-config.json` configure the integrated stack.
  `http_benchmark.py` times query submission through both response EOFs and terminal SQL
  status. It inspects persisted Spider graphs after timing to recover actual hit batch widths.
  `record-scans.sh` logs each archive command and can hold it, fail it, or return a failure
  after a successful real write to force a retry. [HTTP driver](tools/scripts/top-n-benchmark/http_benchmark.py) ·
  [Worker wrapper](tools/scripts/top-n-benchmark/record-scans.sh)
- `check_publication.py` exercises early reads, failure and cancellation on either side
  of publication. `check_storage_restart.py` records persisted root/child states across a
  service restart and submits a fresh control query. Twenty evidence files contain the
  manifests, reference fingerprints, environment, raw timings, fault outcomes and seeded
  API/browser checks. [Publication driver](tools/scripts/top-n-benchmark/check_publication.py) ·
  [Restart driver](tools/scripts/top-n-benchmark/check_storage_restart.py) · [Saved records](tools/scripts/top-n-benchmark/results)

#### Commits through the measured revision

Counts here are per commit and include documentation where present. A file touched by two
commits appears in both rows.

| Commit | Files | +/− lines | Change |
| --- | ---: | ---: | --- |
| `261f2956` | 39 | 1,026/204 | First tree planner, fixed batching, independent hit publication, API and UI. |
| `60deaa13` | 17 | 1,916/0 | Original integrated and engine benchmarks and publication checks. |
| `1f5b25c9` | 1 | 1/1 | Helm chart version for the Spider update. |
| `55207d06` | 4 | 822/0 | Cross-dataset timestamp and blocked-parent recovery fixtures. |
| `054556ab` | 2 | 402/0 | Initial design and fixed-policy prototype report. |
| `5ea03d00` | 3 | 239/26 | Adaptive width, partial suffix pruning and serialized continuation compatibility. |
| `7cfe074c` | 5 | 251/46 | Adaptive engine comparison and clustered-match workload. |
| `056a137e` | 8 | 596/20 | Integrated three-policy benchmark, observed widths and adaptive recovery records. |

#### Checks on the measured implementation

The engine records cover 108 runs through real archive commands. The HTTP records cover
189 submissions through the release-mode binaries, including the two hit-only workloads.
The adaptive fault suite recorded five publication cases, three hit faults and a separate
blocked-root restart. Earlier seeded WebUI and API observations have their own provenance
under “Checks from the original prototype” below. [Binary hashes](tools/scripts/top-n-benchmark/results/adaptive-http-environment.json) ·
[Publication outcomes](tools/scripts/top-n-benchmark/results/adaptive-publication.jsonl) · [Hit faults](tools/scripts/top-n-benchmark/results/adaptive-hit-faults.jsonl)

### 2. Implementation findings

**A metadata timestamp can exclude the wrong winner.** An archive whose indexed timestamps
are all negative can also contain a record emitted at zero. Ranking by the raw archive end
would omit that record in the two-dataset regression. The planner clamps the bound to zero.
An archive exactly on the cutoff also remains eligible because the API breaks timestamp ties
by event ID. [Timestamp regression](tools/scripts/top-n-benchmark/results/timestamp-bounds.json)

**The first hit commit runs below the root.** SQL stores only the root Spider ID. Looking up
a combined query by the hit child's Spider ID cannot identify its collection. The batch helper
supplies the CLP query ID as a graph output for publication, even with a single batch and no
cutoff child. [Hit commit](components/clp-tdl-package/src/task/query/top_n.rs)

**An empty result needs a publication record.** An empty collection is consistent with a
completed zero-match search and with a worker that has yet to write. The hit marker
distinguishes the two. Checking it before rejecting an unsuccessful job also lets a second
reader recover the published table after timeline failure. [Empty, failed and cancelled reads](tools/scripts/top-n-benchmark/results/api-readiness.json)

**Storage restart remains open.** Persisting the CLP query's root ID was sufficient to
reattach after restarting only the coordinator. The pinned Spider storage service failed to
recover a parent waiting on its children. The restart experiment below records the parent
and child states and the outcome of a fresh control query. [Restart record](tools/scripts/top-n-benchmark/results/adaptive-storage-restart.json)

### 3. Benchmark results

#### Setup

The **flat** control dispatched a hit command for every selected archive and exposed results
after root success. **Fixed** doubled the width after an inconclusive check. **Adaptive** used
the last batch's yield when underfilled, quadrupled the width after zero yield, and pruned the
strictly older suffix once full. Both tree plans started with two archives and published hits
independently of the timeline. Their comparison includes the change in MongoDB progress reads
and suffix pruning as well as the width estimate.

In the original fixed-policy HTTP series the HDFS error table took 4.929 s fixed and 2.355 s
flat. Both scanned 32 archives. That result motivated measuring whether a wider second batch
could avoid a scheduling round. All three policies below were measured again in the same
session. [Original HTTP series](tools/scripts/top-n-benchmark/results/http-combined.jsonl)

The HTTP run used one client, one Linux Xeon E5-2630 v3 host with 32 logical CPUs, four Spider
execution managers, MariaDB 10.11.16 and MongoDB 8.0.21 with a 1 GiB WiredTiger cache. Coordinator
polling was 20 ms and the API poll backoff was 10–20 ms. All three policies used the same release
coordinator, API, task package and packaged `clp-s`. The environment record contains the SHA-256
of each binary and the fixture manifest. [Environment and binary hashes](tools/scripts/top-n-benchmark/results/adaptive-http-environment.json) ·
[Stack configuration](tools/scripts/top-n-benchmark/stack-config.json)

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

#### Timing and correctness

The HTTP driver started the clock immediately before `POST /query`. It read the hit stream with
`raw_docs=true&sorted=true&early_hits=true` and the timeline stream concurrently. **Table** is
elapsed time to hit EOF, including for a zero-row response. The driver sampled SQL status
immediately afterward. **Complete** is elapsed time until all requested streams reached EOF
and the driver confirmed SQL success. Browser rendering is outside both measurements. A worker
wrapper counted actual hit and count commands. After timing, the driver read persisted Spider
graphs to count hit tasks per batch. [HTTP driver](tools/scripts/top-n-benchmark/http_benchmark.py)

Each HTTP case had one warm-up and six measured repetitions per policy. Each of the six policy
orderings occurred once. The seven combined cases produced 147 requests and the two hit-only
cases produced 42. The separate engine driver ran real archive commands and MongoDB queries
using a four-slot dispatcher. With hit work pending, at most two slots could be occupied by
count tasks. It ran one warm-up and three measured repetitions per policy and case, rotating
the timing positions. This produced 108 engine trials. The engine times exclude the coordinator,
Spider and the HTTP client.

Both drivers compared ordered event identities and timestamps and the sequence of bucket
timestamps and counts. The controlled fixtures had input-derived references. HDFS hits used
the exhaustive reference and both HDFS histograms were also checked against the ingestion
summaries for the selected archives. All policies matched in all 108 engine trials and 189
HTTP requests, including warm-ups. [Reference generation](tools/scripts/top-n-benchmark/verify_fixtures.py) ·
[Reference digests](tools/scripts/top-n-benchmark/results/oracle-adaptive.json)

#### End-to-end latency

Each cell is median **table / complete** time in seconds across six measured requests. Rows
marked hit-only omit the timeline. [Combined HTTP trials](tools/scripts/top-n-benchmark/results/adaptive-http-combined.jsonl) ·
[Hit-only HTTP trials](tools/scripts/top-n-benchmark/results/adaptive-http-hit-only.jsonl)

| Query | Flat (s) | Fixed (s) | Adaptive (s) |
| --- | ---: | ---: | ---: |
| HDFS errors | 1.790 / 1.793 | 1.942 / 1.984 | 1.789 / 1.838 |
| HDFS match-all | 14.194 / 14.224 | 2.455 / 2.936 | 2.272 / 2.785 |
| Frequent error | 0.524 / 0.529 | 0.450 / 0.505 | 0.410 / 0.459 |
| Fifth archive | 0.390 / 0.393 | 0.364 / 0.395 | 0.387 / 0.429 |
| One old match | 0.453 / 0.456 | 0.521 / 0.545 | 0.472 / 0.521 |
| Timestamp tie | 0.548 / 0.551 | 0.432 / 0.488 | 0.398 / 0.452 |
| No matches | 0.367 / 0.376 | 0.508 / 0.575 | 0.456 / 0.540 |
| Frequent error, hit-only | 0.359 / 0.361 | 0.267 / 0.268 | 0.269 / 0.270 |
| One old match, hit-only | 0.239 / 0.240 | 0.405 / 0.406 | 0.358 / 0.360 |

On HDFS errors, adaptive reduced median table latency by 7.9% relative to fixed. Fixed took
1.876–2.257 s and adaptive took 1.748–1.852 s. Comparing the two policies within each repetition,
the savings ranged from 0.075 to 0.420 s, with a median paired saving of 0.144 s. Adaptive was
within 1 ms of the flat table median at the reported precision. Its full-query median was 45 ms
longer than flat.

On HDFS match-all, each tree searched two archives for hits and all 32 for counts. The adaptive
table was ready 0.534 s before timeline EOF (median of within-request differences). On HDFS
errors that interval was 0.056 s. Both tree policies chose identical hit batches on match-all,
so their timing difference does not establish a benefit from the width estimate in that case.
Across the seven combined workloads, SQL was still running at hit EOF in 42/42 adaptive and
42/42 fixed measured requests. The flat control had already succeeded in all 42.

#### Batch decisions

Each sequence gives the number of hit tasks in successive Spider batches. There was one count
command per selected archive in every combined query. Hit-only queries had zero count commands.

| Combined query | Selected archives | Fixed hit batches | Adaptive hit batches |
| --- | ---: | --- | --- |
| HDFS errors | 32 | 2 → 4 → 8 → 18 | 2 → 18 → 12 |
| HDFS match-all | 32 | 2 | 2 |
| Frequent error | 24 | 2 → 4 | 2 → 2 |
| Fifth archive | 24 | 2 → 4 | 2 → 8 |
| One old match | 24 | 2 → 4 → 8 → 10 | 2 → 8 → 14 |
| Timestamp tie | 24 | 2 → 4 | 2 → 2 |
| No matches | 24 | 2 → 4 → 8 → 10 | 2 → 8 → 14 |

**Underfilled table.** On HDFS errors the first two archives returned five hits. Adaptive
requested 18 more to fill a deficit of 45. Those archives supplied seven more hits, so the
final batch took the remaining 12. A one-archive-at-a-time replay first satisfied the cutoff
at archive 28. By then the adaptive run had already dispatched archives 29–32. The measured
saving came from removing a submission round. The one-old-match and zero-match queries also
saved a round, but both still had to exhaust the selection. Flat dispatch had the lowest
table latency on both.

**Full table with overlapping bounds.** For frequent errors and the timestamp tie, the first
batch filled the requested table. Only two further archives had competitive bounds. Adaptive
searched just those two. Fixed searched four. In the tie case, four archives could supply the
same newest timestamp and checking the second batch preserved the exhaustive winning event ID.

**Matches clustered beyond the pilot.** On the fifth-archive query both pilot archives returned
zero. Adaptive widened to eight, fixed to four. Both found the same 50 rows in two rounds.
Adaptive scanned four additional archives and took longer to deliver the table in every pair.
The pilot can miss a nearby cluster completely.

#### Archive-engine latency

Each cell is median **table / complete** time in seconds over three measured runs. The dispatch
model and timing boundary differ from the HTTP setup. The difference between the tables is
therefore unsuitable as an estimate of Spider overhead. [Combined engine trials](tools/scripts/top-n-benchmark/results/engine-adaptive-combined.jsonl) ·
[Hit-only engine trials](tools/scripts/top-n-benchmark/results/engine-adaptive-hit-only.jsonl)

| Query | Flat (s) | Fixed (s) | Adaptive (s) |
| --- | ---: | ---: | ---: |
| HDFS errors | 1.482 / 1.482 | 1.136 / 1.433 | 0.923 / 1.383 |
| HDFS match-all | 13.047 / 13.047 | 0.690 / 2.528 | 0.682 / 2.537 |
| Frequent error | 0.387 / 0.387 | 0.116 / 0.231 | 0.084 / 0.195 |
| Fifth archive | 0.251 / 0.251 | 0.089 / 0.184 | 0.121 / 0.218 |
| One old match | 0.239 / 0.239 | 0.197 / 0.292 | 0.166 / 0.274 |
| Timestamp tie | 0.363 / 0.363 | 0.098 / 0.204 | 0.083 / 0.212 |
| No matches | 0.180 / 0.181 | 0.165 / 0.235 | 0.151 / 0.226 |
| Frequent error, hit-only | 0.243 / 0.243 | 0.089 / 0.090 | 0.091 / 0.091 |
| One old match, hit-only | 0.136 / 0.136 | 0.169 / 0.169 | 0.160 / 0.160 |

The archive-engine and HTTP series agree on the direction of the two scheduling trade-offs.
On HDFS errors, removing a batch reduced engine table latency from 1.136 s to 0.923 s. For
matches clustered in the fifth archive, dispatching four additional searches increased it
from 0.089 s to 0.121 s.

### 4. Fault tolerance and compatibility

The adaptive fault trials used the real coordinator, Spider, archive commands, databases and
HTTP API. The worker wrapper held or failed a specified command so the test could control which
side of publication the fault occurred on. For the first five cases below, the driver observed
SQL `Running` after reading the complete hit stream. [Publication trials](tools/scripts/top-n-benchmark/results/adaptive-publication.jsonl) ·
[Hit fault trials](tools/scripts/top-n-benchmark/results/adaptive-hit-faults.jsonl)

| Fault or condition | Observed result |
| --- | --- |
| Hold one count, then release | Client read 50 hits while the count was held. Query succeeded with 24 buckets and 24,576 matches. |
| Hold one count on a zero-match query | Hit stream ended successfully with zero rows. Timeline later succeeded with zero buckets. |
| Restart only the CLP coordinator after publication | Coordinator reattached to the same Spider root. Timeline succeeded with the expected 24 buckets. |
| Exhaust count retries after publication | CLP failed and the timeline returned HTTP 500. A new early-hit request returned the original 50 rows. |
| Cancel after publication | CLP cancelled the query and the timeline returned HTTP 500. A new early-hit request returned the original 50 rows. |
| Fail a hit task after its archive write, then allow a retry | The archive ran twice. The job succeeded with the expected 50 ordered hits and 24 buckets. |
| Exhaust hit retries before publication | CLP failed. The early-hit request returned HTTP 500. |
| Cancel before publication | CLP cancelled the query. The early-hit request returned HTTP 500. |

#### Spider storage restart

With 50 hits published and a count worker paused, Spider recorded root 1241 of CLP query 275 as
`BlockingOnChildren`. The test stopped the coordinator, Spider storage, scheduler and all four
execution managers. It retained MariaDB, MongoDB and the API, released the worker gate, then
restarted the services. On coordinator reattachment Spider storage reported a missing root in
its cache and shut down. CLP failed the query. The API continued to serve the 50 hits.

On a second startup a new control query succeeded. Root 1241 still showed `BlockingOnChildren`
both immediately and 15 seconds later. By the latter observation all its children had succeeded.
This repeated the original fixed-policy failure at the same Spider revision. A coordinator-only
restart against live storage passed in the separate trial above. [Adaptive restart record](tools/scripts/top-n-benchmark/results/adaptive-storage-restart.json) ·
[Fixed-policy restart record](tools/scripts/top-n-benchmark/results/storage-restart.json)

#### Checks from the original prototype

**Timestamp bound across datasets.** An engine fixture used real compression, search and MongoDB.
One archive supplied hits at 7,000 and −5,000 ms. A second archive reported an end of −20,000 ms
and contained a record with no timestamp, emitted at zero. Using the raw archive end skipped
that record. Clamping the upper bound at zero returned the expected rows at 7,000 and 0 ms
and all four timeline buckets. [Timestamp fixture and results](tools/scripts/top-n-benchmark/results/timestamp-bounds.json)

**Native WebUI and existing clients.** Headless Chromium exercised three seeded jobs. A proxy
supplied the query ID and dataset metadata, the real API served the streams, and the test set
the database states. Each job showed the final row, “Computing timeline…” and the cancellation
control while running. The row remained visible when the final label became “Success”,
“Timeline failed” or “Cancelled”. Separate seeded API checks covered reconnect, the default
wait for success, an empty published table and a successful flat job without a hit marker.
[Browser observations](tools/scripts/top-n-benchmark/results/browser-readiness.json) ·
[API compatibility checks](tools/scripts/top-n-benchmark/results/api-readiness.json)

### 5. Measurement limits

Two HTTP attempts were discarded before the retained series (CLP job IDs 78–266). A warm-up
exposed a worker using an older task package. The workers were restarted and the sparse workload's
batch widths were verified. A later attempt stopped on HTTP 500 when MongoDB exited with code
139. The underlying cause was undetermined. The full series, including warm-ups, was restarted
with the same 1 GiB WiredTiger setting for every plan. [Run environment and discarded attempts](tools/scripts/top-n-benchmark/results/adaptive-http-environment.json)

The host's one-minute load average ranged from 15.75 to 24.73 during the HTTP series. Six
paired repetitions on one host with one active query show the cost of these batch decisions
for these archive distributions. Concurrency, a different first width or a different zero-yield
multiplier would require separate measurements. The storage restart failure remains the rollout
blocker independently of latency.

## Appendix. Reproducing the runs

To reproduce the historical tables, use CLP `056a137e` and Spider `56de3d7c`.
For the direct dependency graph, use matching release builds from this branch and Spider `e8bbfbe5`.
Both setups require the CLP coordinator, API server and task package, and a packaged `clp-s` with its runtime libraries. The launcher describes
the required binary paths, credentials, local ports and four-worker configuration. Use disposable
MariaDB and MongoDB instances. The PR #612 run used MongoDB 8.0.32 and the earlier run
used 8.0.21. Both used `--wiredTigerCacheSizeGB 1` and MariaDB 10.11.16. Create the two databases in MariaDB and grant the benchmark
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
the exhaustive reference from the same fixture used in the HTTP run. For the seven-case run,
include `hdfs_all hdfs_error` in the cases array below before starting either driver. Pass
`--hdfs-ingest <ingestion-summary-directory>` to the verifier to check the two HDFS histograms
independently.

```bash
cases=(dense sparse tie empty late_dense)
python "$bench/run.py" --work "$work" --clp-s "$TOPN_CLP_S" \
  --uri mongodb://127.0.0.1:57281/topn_engine --plans flat fixed adaptive --cases "${cases[@]}" --out "$work/engine.jsonl"
python "$bench/verify_fixtures.py" --manifest "$work/manifest.json" \
  --engine "$work/engine.jsonl" --out "$work/oracle.json"
```

Start `bash "$bench/service.sh" spider` and `bash "$bench/service.sh" api` in separate terminals
with the same environment. The HTTP driver starts a coordinator for each plan and records a
warm-up and six timed repetitions per policy. To run the hit-only comparison, use `--hit-only --cases dense sparse`
on both drivers with fresh output filenames and the matching hit-only engine reference. For
the PR #612 validation, pass `--repetitions 1` to the engine driver and keep six for HTTP.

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
