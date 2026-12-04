# Top-N search on Spider — prototype report

The prototype returns the final top-N table as soon as the hit branch finishes, while the
timeline continues counting. On the 32-archive HDFS match-all query, the adaptive policy
searched two archives for hits and all 32 for counts. The final table reached the client
in a median of **3.210 s**, against **14.817 s** for flat dispatch. All 84 timed combined
requests using a tree delivered their complete table while SQL still reported the job running.
A query with a single match in the oldest archive shows the cost of batching. All plans
searched the same 24 archives for hits. Flat dispatch delivered the table in 0.578 s median,
against 0.811 s for adaptive and 1.207 s for constant width. [Design](query-early-termination.md)

We measured this on December 3, 2026. The implementation is CLP `91eb91cb` on
`early-termination/prototype`, with Spider `e8bbfbe5`. The branch also contains a benchmark
checkout for a constant-width policy.
All policies use the same archive search and, where a tree is used, the same task dependency.
The main rollout issue is a Spider storage restart with an active child. [Spider PR #612](https://github.com/y-scope/spider/pull/612) · [Restart evidence](#storage-restart-with-an-active-child)

## 1. Detailed changelist

The CLP prototype adds **999 source lines** and removes **166**, including deployment code.
The full branch diff adds **7,019 lines** and removes **215** across 90 files. Both columns
compare base `90b89523` with `e9d67f51`, the snapshot containing the measured runtime,
benchmark evidence and design. A line edited several times on the branch is counted by its
final diff against the base.

| Area | Source (+added / −removed) | All changes (+added / −removed) |
| --- | ---: | ---: |
| Query coordinator and shared graph construction | +447 / −50 | +699 / −53 |
| CLP task package | +378 / −60 | +410 / −99 |
| Results API, WebUI and schemas | +150 / −38 | +229 / −38 |
| Spider integration and deployment | +24 / −18 | +34 / −25 |
| **Implementation subtotal (43 files)** | **+999 / −166** | **+1,372 / −215** |
| Benchmark drivers, fixtures and fault tests | 0 / 0 | +2,011 / 0 |
| Recorded benchmark and fault-test results | 0 / 0 | +2,919 / 0 |
| Design and prototype report | 0 / 0 | +717 / 0 |
| **Full branch (90 files)** | **+999 / −166** | **+7,019 / −215** |

Source includes production Rust and TypeScript, hand-written Cargo manifests, worker image
build files, Compose and Helm. The all-changes column also counts Rust tests embedded in
source files, the WebUI test file, generated API schemas and types, and `Cargo.lock`.
The last three rows account for the benchmark and documentation files added alongside the
implementation. The full-branch total can be reproduced with `git diff --shortstat 90b89523 e9d67f51`.

**Coordinator and graph construction.** The coordinator (5 files) freezes the dataset, UUID,
execution policy and upper timestamp bound of each selected archive. It chooses the plan and
records the root Spider ID. SQL `num_tasks` records the number of selected archives on a tree.
Shared Rust types (4 files) serialize the selection into `TopNSearch`. Its graph builder
places each archive task index in the cutoff’s `wait_for` and carries the unopened suffix
directly into the cutoff. A graph output supplies the CLP query ID to the hit commit, since
SQL records only the root Spider ID. [Planner](components/query-coordinator/src/job_handle/query/plan.rs) ·
[Job lifecycle](components/query-coordinator/src/job_handle/lifecycle.rs) · [Graph builder](components/clp-rust-libs/clp-rust-utils/src/task_io/top_n.rs)

**CLP task package** (7 files). `start_search` submits sibling hit and timeline jobs.
`finish_hit_batch` reads the primary after the hit tasks succeed and submits the next
eligible child if necessary. `publish_hits` upserts the readiness marker under the SQL row
lock. The timeline child runs one count command per selected archive without a hit limit
and supplies all contributions for the root commit. [Hit tasks](components/clp-tdl-package/src/task/query/top_n.rs) ·
[Archive commands](components/clp-tdl-package/src/task/query/search.rs)

**API, schemas and WebUI.** The results API (4 files) accepts `early_hits`. For a finite
combined request it polls SQL status and the primary MongoDB collection and releases the
reader on publication or SQL success. The worker and API share an event filter so readiness
markers never count as hits. The WebUI and schemas (14 files) expose the parameter, opt the
native table into early delivery and track hit and timeline EOF by job ID. A user can export
a completed table and cancel an outstanding timeline. [Results client](components/api-server/src/client/query/results.rs) ·
[Event filter](components/clp-rust-libs/clp-rust-utils/src/job_config/mod.rs) ·
[Search state](components/webui/packages/client/src/pages/SearchPage/SearchState/index.tsx) · [API schema](docs/src/_static/generated/api-server-openapi.json)

**Spider integration** (9 files). Cargo, the worker image, Compose and Helm pin a matching
Spider revision so storage enforces the submitted task edges. Compression task descriptors
supply an empty dependency list. The live benchmark ran native release binaries. The
deployment checks verified image resolution in Compose and Helm. [Cargo pins](Cargo.toml) ·
[Worker image](tools/docker-images/clp-spider-worker/Dockerfile) · [Helm values](tools/deployment/package-helm/values.yaml)

The benchmark has two independent ways to observe work. A wrapper logs every real `clp-s`
invocation, including retries. After timing ends, the HTTP driver reads the persisted Spider
graphs and counts the hit tasks in each batch. The direct engine driver runs `clp-s` and
MongoDB queries without the coordinator or Spider. This makes it possible to check the
returned events, the number of archive commands and the actual batch widths for the same
request. [HTTP driver](tools/scripts/top-n-benchmark/http_benchmark.py) · [Scan recorder](tools/scripts/top-n-benchmark/record-scans.sh) · [Engine driver](tools/scripts/top-n-benchmark/run.py)

## 2. Benchmark setup

We wanted to know when early termination saves archive work, what the user gains by separating
the table from the timeline, and how much the choice of batch width matters. All three tree
policies start with two archives. One query runs at a time on four Spider execution managers
on a single Xeon E5-2630 v3 host with 32 logical CPUs. MariaDB 10.11.16 stores job state.
MongoDB 8.0.32 stores search results with a 1 GiB WiredTiger cache. The coordinator polls
at 20 ms, and the API polls with a 10–20 ms backoff.

| Plan in the results | How the next hit batch is chosen |
| --- | --- |
| Flat | Submit all selected archives. For a combined query each task runs both a hit command and a count command, and the client waits for SQL success. |
| Constant width (`constant`, benchmark checkout) | Search two archives per batch. Stop when the Nth hit outranks the largest unopened bound. At Spider’s final permitted depth, dispatch the whole remainder. |
| Fixed doubling (`fixed`) | Use the same Nth-row read and stopping rule as constant width. Double the width after each batch. |
| Adaptive (`adaptive`) | Forecast width from the distinct hits gained while under N. At N, trim every strictly older archive from the suffix and double the width over the eligible prefix. |

Constant width versus doubling isolates the growth schedule. Adaptive versus doubling also
changes the MongoDB progress read and how much of the remaining selection can be pruned at
one boundary. Flat versus a tree includes the effect of publishing hits independently of the
timeline. Those distinctions matter when two policies run the same number of scans but
produce different table times.

### Workloads and reference answers

The 24 controlled archives each contain 8,192 records. The HDFS sample comprises 32 of 658
archives, selected across their end-time range, with 28,678,263 events and 238,890,153
compressed bytes. Every combined query uses one-minute buckets. The two hit-only workloads
use the same query and N as their combined counterparts. [Fixture manifest](tools/scripts/top-n-benchmark/results/fixtures.json) · [Query definitions](tools/scripts/top-n-benchmark/run.py)

| Query | What it exercises | N | Matches | Occupied buckets |
| --- | --- | ---: | ---: | ---: |
| HDFS match-all | Every archive contributes counts, newest archives fill the table | 50 | 28,678,263 | 2,900 |
| HDFS errors | `message:"* ERROR *"` across overlapping archive time ranges | 50 | 445 | 144 |
| Frequent error | `severity:"error"` throughout the controlled corpus | 50 | 24,576 | 24 |
| Fifth archive | All matches lie just beyond the pilot, in the fifth archive | 50 | 8,192 | 1 |
| One old match | `rare:true` matches once in the oldest archive | 50 | 1 | 1 |
| Timestamp tie | `boundary:true` gives competing events at the upper bound | 1 | 24 | 21 |
| No matches | `severity:"absent"` exhausts the selection | 10 | 0 | 0 |

For each request the driver compared **ordered event identities and timestamps** with an
exhaustive scan. For combined requests it also compared the ordered bucket timestamps and
counts. The controlled corpus has answers computed from its generated input, and the HDFS
histograms have an independent check against ingestion summaries. These checks catch
selecting the wrong event at a tie as well as returning the wrong number of results.
[Reference verifier](tools/scripts/top-n-benchmark/verify_fixtures.py)

### What the clock measures

Timing starts just before the HTTP `POST /query`. The driver opens the sorted raw-hit stream
with `early_hits=true` and the timeline stream concurrently. **Table** ends when the client
receives hit EOF, including for a zero-row table. **Complete** ends when every requested
stream has reached EOF and the client has observed SQL success. Browser rendering is outside
these measurements. SQL status is sampled again at hit EOF to determine whether the client
actually received a final table while the query was running.

For combined queries, the driver ran a warm-up and four complete timed rounds, rotating
the policies so each occupied every timing position once. Each policy block started its
own coordinator. The direct-engine series used one warm-up and one measured trial per
combination. All 72 trials matched the reference. They overlapped compilation, so we use
them to check correctness and batch selection. All client latencies below come from the
HTTP run. [Benchmark environment and binary hashes](tools/scripts/top-n-benchmark/results/batch-width-environment.json)

## 3. Results

### Combined search and timeline

Each cell is median **table / complete** time in seconds across four timed requests. All
140 retained requests, including the 28 warm-ups, returned the expected hits and histogram.
Every measured tree request (84/84) delivered the complete table while SQL still reported
the query running. All 28 measured flat requests had already succeeded by table EOF.
[Combined HTTP trials](tools/scripts/top-n-benchmark/results/batch-width-http-combined.jsonl)

| Query | Flat | Constant width | Fixed doubling | Adaptive |
| --- | ---: | ---: | ---: | ---: |
| HDFS match-all | 14.817 / 14.832 | 3.289 / 3.879 | 3.124 / 3.799 | 3.210 / 3.866 |
| HDFS errors | 3.258 / 3.267 | 2.493 / 2.593 | 3.633 / 3.831 | 3.161 / 3.352 |
| Frequent error | 0.901 / 0.902 | 1.228 / 1.310 | 2.299 / 2.418 | 1.262 / 1.324 |
| Fifth archive | 0.838 / 0.842 | 0.908 / 1.047 | 1.113 / 1.256 | 0.521 / 0.582 |
| One old match | 0.578 / 0.585 | 1.207 / 1.276 | 1.617 / 1.774 | 0.811 / 0.873 |
| Timestamp tie | 1.654 / 1.660 | 0.709 / 0.791 | 1.980 / 2.099 | 0.902 / 0.968 |
| No matches | 0.568 / 0.574 | 0.988 / 1.153 | 1.256 / 1.787 | 0.691 / 1.012 |

On HDFS match-all, all three tree policies found the final 50 hits in the two-archive
pilot. The adaptive table arrived **11.607 s earlier** than flat at the median of the four
within-round differences. It arrived **0.655 s before the histogram** in the same request
(median). This is the benefit of skipping 30 hit scans and publishing the table while the
timeline finishes. The three tree policies chose identical hit batches on this query.

HDFS errors behaved differently. Constant width had the lowest table median at 2.493 s, yet
it beat adaptive in only two of four paired rounds. Adaptive beat doubling in all four, with
a median paired saving of 0.363 s. The following ranges give the smallest and largest
observed **table** times in seconds. Four observations on a shared machine support a clear
work-count comparison and a much weaker ranking when the latency ranges overlap.

| Workload | Flat range | Constant range | Doubling range | Adaptive range |
| --- | ---: | ---: | ---: | ---: |
| HDFS match-all | 13.840–24.514 | 2.442–6.118 | 2.427–3.460 | 2.642–3.675 |
| HDFS errors | 1.779–4.909 | 2.276–4.121 | 3.460–3.839 | 2.264–3.564 |

**Measured population.** After the combined warm-up and four complete rounds, MongoDB exited
with code 139 during query 143. Its log reported “Too many open files” at a soft limit of
1,024. We excluded the entire interrupted round, including the one request that had finished.
A fresh results cache with a verified limit of 64,000 stayed up. During the next warm-up,
query 158 exceeded its 10 s archive-task timeout. MongoDB logged writes taking 15–20 s and
MariaDB logged slow commits. A fresh CLP and Spider setup also failed an untimed smoke check.
The table uses the four complete position-balanced rounds preceding these failures.

### Hit-only search

The two hit-only workloads measure the cost of each policy when the client requests only the
ordered table. All four policies ran with MongoDB’s data and journal on
tmpfs, after the disk-backed results cache and database stalls made further combined timing
unreliable. MariaDB and the archives remained on disk. Compare policies **within this table**.
Subtracting these times from the combined times would mix the effect of a timeline with a
change in result-cache storage. [Hit-only HTTP trials](tools/scripts/top-n-benchmark/results/batch-width-http-hit-only.jsonl)

Each cell is median **table / complete** time in seconds across eight timed requests.
All 72 requests including warm-ups matched the reference, ran zero count commands and had the
expected persisted batch widths. All 64 timed requests reported SQL success by table EOF.

| Query | Flat | Constant width | Fixed doubling | Adaptive |
| --- | ---: | ---: | ---: | ---: |
| Frequent error, hit-only | 2.188 / 2.190 | 4.791 / 4.792 | 2.666 / 2.667 | 3.311 / 3.312 |
| One old match, hit-only | 1.120 / 1.121 | 8.393 / 8.394 | 5.496 / 5.498 | 1.514 / 1.515 |

With one match in the oldest archive, all policies opened 24 archives. Constant width needed
nine rounds, doubling needed four and adaptive needed three. Adaptive delivered the table
earlier than either of the other tree policies in seven of eight paired rounds. The frequent
error illustrates how variable the timing was: adaptive searched exactly four archives
in every request, yet its observed table times ranged from **0.334 to 59.625 s**. The
59.625 s observation is included. The scan counts and round counts are reproducible on this
fixture, while absolute latency is sensitive to conditions on the shared host.

### Batch decisions

Each entry below gives the number of **hit archives** opened in successive batches. Flat
dispatch opens all 24 controlled archives or all 32 HDFS archives in one job. The timeline
always counts that full selection. A multiplication sign denotes repeated batches of the same
width, so `7 × 2, 18` means seven batches of two and a final batch of 18. [Combined engine records](tools/scripts/top-n-benchmark/results/batch-width-engine-combined.jsonl) · [Hit-only engine records](tools/scripts/top-n-benchmark/results/batch-width-engine-hit-only.jsonl)

| Workload | Constant width | Fixed doubling | Adaptive |
| --- | --- | --- | --- |
| HDFS match-all | 2 | 2 | 2 |
| HDFS errors | 7 × 2, 18 | 2, 4, 8, 16 | 2, 18, 12 |
| Frequent error or timestamp tie | 2, 2 | 2, 4 | 2, 2 |
| Fifth archive | 2, 2, 2 | 2, 4 | 2, 8 |
| One old match or no matches | 7 × 2, 10 | 2, 4, 8, 10 | 2, 8, 14 |
| One old match, hit-only | 8 × 2, 8 | 2, 4, 8, 10 | 2, 8, 14 |

On HDFS errors the pilot supplied five hits for a top-50 query. At that rate the deficit of
45 calls for 18 more archives. Those archives supplied just seven additional hits, so
adaptive opened the remaining 12. Doubling reached a usable cutoff after 30 archives and
skipped two. Constant width ran out of tree depth: at the eighth combined batch it had to
open all 18 remaining archives. The policies trade off how many scheduling rounds they
need against how many archives they open before seeing another result.

On the fifth-archive query the pilot found nothing. Constant width reached the cluster in
three rounds and doubling reached it in two, both after six scans. Adaptive also needed two
rounds, but its fourfold expansion committed it to ten scans. A zero-hit pilot cannot tell
whether matches are just beyond the pilot or at the far end of the selection.

### Check on the branch runtime

A separate run at the application revision (`91eb91cb`) exercised its three selectable plans
with one warm-up and six timed repetitions per workload. All **189 HTTP requests** and
**54 direct-engine trials** matched the reference. For all 84 timed combined tree queries
the table arrived while SQL was still running. For all 42 timed combined flat queries SQL
had succeeded by table EOF.

On HDFS match-all the median **table / complete** times in seconds were **13.102 / 13.117**
flat, **2.201 / 2.702** with fixed doubling and **2.244 / 2.787** with adaptive batching.
On HDFS errors they were **1.710 / 1.711**, **1.952 / 2.000** and **1.777 / 1.829**.
The hit-only numbers in that series come from a full rerun: the disposable MongoDB
container exited with code 139 after 26 requests in the first block. The complete block
was excluded. This series verifies the branch runtime independently of the constant-width
checkout. [Combined HTTP records](tools/scripts/top-n-benchmark/results/control-dependency-http-combined.jsonl) ·
[Hit-only HTTP records](tools/scripts/top-n-benchmark/results/control-dependency-http-hit-only.jsonl) ·
[Environment and discarded block](tools/scripts/top-n-benchmark/results/control-dependency-environment.json)

## 4. Implementation findings and fault tests

**A write can precede task success.** We held a pilot archive immediately after the core
successfully wrote its candidates. MongoDB then contained 50 distinct candidates from each
of the two archives. The persisted Spider graph listed archive tasks 0 and 1 in
`finish_hit_batch.wait_for`. During the hold there was no cutoff index, hit marker or
child hit batch. This exercised the window in which a reader could see enough candidates
for a plausible but premature decision. [Dependency test](tools/scripts/top-n-benchmark/check_cutoff_dependency.py) · [Recorded observations](tools/scripts/top-n-benchmark/results/control-dependency-faults.jsonl)

```mermaid
flowchart TD
    held["100 candidates stored · one archive task still held"]
    retry["Retry writes the same candidates"]
    success["Last archive task succeeds"]
    child["Cutoff submits a direct child"]
    fail["Batch fails · table stays private"]
    held -->|Release| success
    held -->|Fail first attempt| retry
    retry -->|Release| success
    retry -->|Exhaust attempts| fail
    success --> child
```

Release and successful retry both produced the reference 50 hits and 24 buckets (24,576
matches). The retry still saw exactly 100 distinct candidates before it was released.
Exhausting both attempts left the 100 candidates in MongoDB, returned HTTP 500 to the early
reader and produced no successor. Spider owned task completion throughout the test.

**A published empty result needs a marker.** Holding a count task let the client finish the
hit stream even when there were no hit documents. The success case published 50 hits while
SQL was running. Repeating the read after a timeline failure or cancellation returned the
same 50 hits, while the timeline request returned HTTP 500. Hit-side failure or cancellation
before publication returned HTTP 500 to the hit reader. [Five timeline-side checks](tools/scripts/top-n-benchmark/results/control-dependency-publication.jsonl) · [Three hit-side checks](tools/scripts/top-n-benchmark/results/control-dependency-hit-faults.jsonl)

**The upper bound must cover timestamps the core actually emits.** In a two-dataset fixture,
an archive whose explicit timestamps ended at −20,000 ms contained a record with no timestamp.
The core returned it at zero. Using the raw metadata end hid that record behind a −5,000 ms
hit. Clamping the bound at zero returned the expected rows at 7,000 and 0 ms and all four
timeline buckets. [Fixture and results](tools/scripts/top-n-benchmark/results/timestamp-bounds.json)

### Storage restart with an active child

Restarting only the coordinator with a count still running preserved the published hits and
allowed the query to finish. Restarting Spider storage is the rollout blocker. For query 243,
Spider root 717 was waiting on its children. Its hit branch had succeeded, its 50 hits were
public and timeline child 719 was running. With the API and databases still live, we stopped
the coordinator and Spider, released the count task and started Spider on the same database.
Storage rejected the persisted child during startup. The coordinator could not reattach.
SQL still reported the query running, and the API returned the same 50 hits. Tree planning
therefore remains opt-in. [Restart record](tools/scripts/top-n-benchmark/results/control-dependency-storage-restart.json) · [Spider recovery code](https://github.com/y-scope/spider/blob/e8bbfbe5/components/spider-storage/src/state/runtime.rs)

## 5. Reproducing the comparison

| Git checkpoint | What can be reproduced |
| --- | --- |
| `91eb91cb` | Application runtime with flat dispatch, fixed doubling and adaptive batching. The fault-injection and three-plan benchmark records are in `7220290d`. |
| `3140a5f0` | Four-policy benchmark checkout. The same task package accepts a constant width in addition to the two growth policies, and the drivers record each policy separately. All 329 workspace Rust tests, the eight focused graph tests and Rust lint passed on this checkout. |
| `709af9de` | Restores the application and benchmark drivers. Its complete Git tree is identical to the pre-experiment checkout, `81af664b`. |
| `1a8bb339` | Records the four-policy run, including per-request timings, archive counts, binary hashes, storage settings and discarded attempts. |

For the four-policy run, check out `3140a5f0` locally and build the coordinator, API and
CLP task package from that checkout. Use its benchmark drivers as well. On the branch tip,
the query planner accepts `fixed` and `adaptive` as its tree policies.

Start with fresh CLP and Spider databases together and a fresh MongoDB results cache.
The timeline commit resolves the Spider root ID through the CLP query table. In an untimed
setup check, resetting only Spider reused a root ID that still identified a completed CLP
query. The timeline marker went to that query’s collection. The timed runs use a consistent
set of databases. [Timeline commit](components/clp-tdl-package/src/task/query/commit.rs)

Use a private `CLP_HOME`. Point `CLP_BIN` to the release coordinator, API and task package,
`SPIDER_BIN` to the Spider `e8bbfbe5`
release binaries, and `TOPN_CLP_S` to the packaged core executable with its runtime libraries.
The launcher lists the required credentials and ports. From the repo root, with CLP’s
job-orchestration Python environment active, create the CLP tables and seed the fixtures.
[Service launcher](tools/scripts/top-n-benchmark/service.sh) · [Stack configuration](tools/scripts/top-n-benchmark/stack-config.json)

```bash
bench="$PWD/tools/scripts/top-n-benchmark"
export TOPN_ARCHIVES="$work/archives"
bash "$bench/service.sh" configure
python -m clp_py_utils.create-db-tables --config "$CLP_HOME/clp.json" --storage-engine clp-s
python "$bench/fixtures.py" --work "$work" --clp-s "$TOPN_CLP_S" --config "$CLP_HOME/clp.json" \
  --hdfs-archives "$hdfs_archives" --hdfs-metadata "$hdfs_metadata"
```

The HDFS archive set, its metadata and the ingestion summaries are inputs to the full
seven-case run. The five controlled cases can be generated locally. Generate the reference
and HTTP measurements from the same manifest because regenerating archives assigns new IDs.
Start the Spider and API processes with `bash "$bench/service.sh" spider` and
`bash "$bench/service.sh" api` in separate terminals before running the HTTP driver.

```bash
plans=(flat fixed constant adaptive)
cases=(dense late_dense sparse tie empty hdfs_all hdfs_error)
python "$bench/run.py" --work "$work" --clp-s "$TOPN_CLP_S" \
  --uri mongodb://127.0.0.1:57281/topn_engine --plans "${plans[@]}" --cases "${cases[@]}" \
  --batch 2 --slots 4 --repetitions 1 --out "$work/engine.jsonl"
python "$bench/verify_fixtures.py" --manifest "$work/manifest.json" --engine "$work/engine.jsonl" \
  --hdfs-ingest "$hdfs_ingest" --out "$work/oracle.json"
python "$bench/http_benchmark.py" --config "$CLP_HOME/clp.json" --api http://127.0.0.1:54763 \
  --scans "$CLP_HOME/logs/scans.tsv" --storage-config "$CLP_HOME/storage.json" \
  --manifest "$work/manifest.json" --plans "${plans[@]}" --cases "${cases[@]}" --batch 2 \
  --repetitions 4 --oracle "$work/engine.jsonl" --out "$work/http.jsonl" \
  --coordinator-command bash "$bench/service.sh" coordinator
```

The combined timing table uses the single four-round rotation shown above. Configure
the disposable MongoDB container with `--ulimit nofile=64000:64000` to avoid file-descriptor
exhaustion in longer series. Both setups use `--wiredTigerCacheSizeGB 1`.

For hit-only HTTP trials set `--repetitions 8`. Use `--hit-only --cases dense sparse` in both
drivers, fresh output paths and the matching hit-only engine reference. The timed hit-only
series used MongoDB tmpfs mounts of 3 GiB at `/data/db` and 64 MiB at `/data/configdb`.
MariaDB and the archives remained on disk. The dedicated fault drivers use the
worker wrapper to hold or fail the core process. The restart driver owns its Spider and CLP
processes and needs a freshly configured and seeded stack with only MariaDB and MongoDB
running. [Batch dependency test](tools/scripts/top-n-benchmark/check_cutoff_dependency.py) ·
[Publication and retry tests](tools/scripts/top-n-benchmark/check_publication.py) · [Storage restart test](tools/scripts/top-n-benchmark/check_storage_restart.py)

<details>
<summary>Building the matching container images</summary>

The timings above use native binaries. To exercise the packaged runtime, build the Spider
images in the Spider checkout at `e8bbfbe5` with its submodules initialized.

```bash
for service in scheduler storage worker; do
  docker build --target "$service" -f tools/docker/Dockerfile \
    -t "localhost/spider/$service:pr612-e8bbfbe" .
done
```

From the CLP checkout, build and tag the package and worker. Compose can then use the local
package image and `SPIDER_PULL_POLICY=missing`. For Helm, preload the CLP package and worker
plus Spider storage and scheduler on the nodes, or override their repositories with a registry
the cluster can read. [Compose defaults](tools/deployment/package/compose.clp-spider.yaml) · [Chart values](tools/deployment/package-helm/values.yaml)

```bash
task docker-images:package docker-images:spider-worker
for image in clp-package clp-spider-worker; do
  docker tag "$(cat "build/$image-image.id")" "localhost/clp/$image:pr612-e8bbfbe"
done
```

</details>
