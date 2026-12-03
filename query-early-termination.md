# Top-N search on Spider

**Status.** Prototype on `early-termination/prototype`, based on CLP `90b89523`. The first
implementation (`261f2956`) uses Spider job trees to stop issuing archive searches and to
publish hits independently of the timeline. The second (`5ea03d00`) chooses the next batch
from the number of hits the preceding batch supplied. Tree planning is disabled by default.
[Prototype report](query-early-termination-prototype-report.md)

A query for the newest 50 errors and a minute-by-minute count has two answers. Finding the
50 newest errors can finish as soon as every unopened archive is too old to contribute a
row. Computing the histogram requires every selected archive. CLP submits those searches
as sibling Spider jobs. The hit child publishes the table when it finishes, and the root
publishes the histogram when both children finish.

## Assumptions

- **Results cache.** The query has a positive `max_num_results`, written as N below. The
  target is the ordered table a client obtains from exhaustive CLP search with `sorted=true`.
  The optional aggregation is `count_by_time` over the same query and archive selection.
- **Immutable inputs.** A retry uses the original predicate, time range, archive UUIDs and
  contents. The archive index gives an upper bound on timestamps emitted by `clp-s`, with
  the zero-timestamp adjustment described below.
- **Spider job trees.** Workers and services use Spider `56de3d7c`. A regular task may
  submit children. Spider registers the children when the job's regular tasks succeed, and
  runs the job's commit after successful children finish. [Spider child registration](https://github.com/y-scope/spider/blob/56de3d7c/components/spider-storage/src/state/tree_committer/planned_round.rs)

## Background

### Existing Spider search

A client submits one CLP query. The coordinator selects archives across the requested datasets
using inclusive time-range overlap and the retention cutoff at job creation. An archive ending
at zero is exempt from the retention predicate. The coordinator submits one Spider graph with
a regular task for every selected archive and records the Spider job ID in `query_jobs`.
Ordering these tasks newest first still commits the system to searching all selected archives.
[Archive selector](components/query-coordinator/src/job_handle/query/archive_selector.rs) ·
[Flat graph](components/query-coordinator/src/job_handle/query/task_graph.rs)

For a combined query, each task runs `clp-s` twice. The hit command retains up to N local
matches and writes them to MongoDB. The count command visits all matches and writes the
archive's contribution to each occupied time bucket. The root commit merges the contributions.
Both API reads wait for SQL success. This couples the latency of the hit table to the slowest
count task, even if all rows that can enter the table are already in MongoDB.
[Search commands](components/clp-tdl-package/src/task/query/search.rs) ·
[Timeline commit](components/clp-tdl-package/src/task/query/commit.rs)

### Precedent in the Celery scheduler

The Python scheduler keeps a list of remaining archives and dispatches sub-jobs. After a
successful sub-job it can stop a finite search by comparing stored result timestamps with the
next archive end. It skips this check for reducer jobs. Spider gives CLP a place to make a
similar decision inside a query's execution tree, including when a sibling job must continue
aggregating. [Celery completion check](components/job-orchestration/job_orchestration/scheduler/query/query_scheduler.py)

## Goals

1. Skip a hit search only when CLP can prove that it cannot change the ordered top N.
2. Let a client read the **final** table while count-by-time is running. Preserve one submission,
   one query ID, one cancellation target and one final job status.
3. Keep the timeline exact across all selected archives. Make repeated archive execution,
   repeated publication and a client reconnect safe.

## Non-goals

Provisional hit streaming, approximate or partial histograms, and changes to archive-local tie
selection are outside this design. Unlimited searches, file and network output, extraction,
and the Python scheduler follow their existing execution paths. Combining hit and count
collection inside a single `clp-s` scan is a separate core change.

## When is the table final?

Consider a top-2 search. A completed batch supplies events at 120 and 100 ms. There are two
unopened archives. The first has an upper bound of 100 ms, the second a bound of 99 ms.
The first can supply a row at 100 ms whose ID sorts ahead of the current second row. Search
that archive. The second archive can supply neither a newer row nor an equal-timestamp
competitor. Its hit scan can be skipped immediately. Both archives still contribute counts
to the timeline, including events older than 99 ms.

In general, let T be the timestamp of the Nth stored candidate sorted by `timestamp` descending
and `_id` ascending. Adding candidates can only maintain or raise T. Every event in an archive
with upper bound U satisfies `timestamp ≤ U`. Thus **U < T** is sufficient to discard the archive.
Equality keeps it eligible. With fewer than N candidates there is no T, so CLP can finish an
underfilled or empty table only by exhausting the remaining selection. The reference is the
same per-archive candidate set the exhaustive query would have produced. If a tie spans the
Nth row *within* an archive, the core replaces a candidate only for a strictly newer timestamp.
MongoDB applies its ID tie-break to the candidates that the core actually retained.
[Archive-local selection](components/core/src/clp_s/OutputHandlerImpl.cpp)

The coordinator uses `U = max(archive.end_timestamp, 0)` on the archives that passed selection.
An archive can contain only negative explicit timestamps plus a record with a missing timestamp.
Its metadata end can be negative while the core emits the latter record at zero. In the
two-dataset test a raw bound of −20,000 ms hid an event at zero that should have displaced
a hit at −5,000 ms. The clamp costs an extra scan where necessary to preserve the answer.
[Timestamp fallback](components/core/src/clp_s/SchemaReader.hpp) · [Regression fixture](tools/scripts/top-n-benchmark/results/timestamp-bounds.json)

## Job tree and task protocol

The coordinator submits one root job and monitors it through completion. When its
`start_search` task succeeds, Spider registers two child jobs. In the diagram, the frames
show which job owns each task. Rounded nodes are commit tasks. Solid arrows show execution
dependencies on the successful path, and dashed arrows show when a client can read an output.

```mermaid
flowchart TD
    subgraph root["Combined query · Spider root"]
        start["start_search"]
        subgraph hits["Hit child"]
            batches[["Search hit batches and check the cutoff"]]
            publish("publish_hits")
            batches -->|All hit work succeeds| publish
        end
        subgraph timeline["Timeline child"]
            count["count_timeline × selected archives"]
        end
        join{{"Wait for both children"}}
        merge("commit_timeline")
        start --> batches
        start --> count
        publish --> join
        count -->|All count tasks succeed| join
        join --> merge
    end
    publish -.->|Hit marker acknowledged| table["API serves final hits"]
    merge -.->|Timeline marker and SQL success| histogram["API serves final timeline"]
```

The two children can finish in either order. If a count worker is still running when
`publish_hits` writes the marker, the API can already serve the table. If counting finishes
first, Spider waits for the hit child before running the root's timeline commit.

### Task execution for a top-N query

For a request for the newest N matches and a timeline, the hit search processes one batch at a time.
After each batch it decides whether an unopened archive could still contribute a row.
Each pass through the loop submits a new Spider batch. The timeline runs once across the
full selection.

```mermaid
flowchart TD
    start["start_search"]
    batch["clp_s_search<br/>One task per archive in this batch"]
    cutoff{"check_cutoff<br/>Can an unopened archive still contribute?"}
    publish("publish_hits")
    count["count_timeline<br/>One task per selected archive"]
    merge("commit_timeline")

    start --> batch
    batch -->|Batch succeeded, archives remain| cutoff
    cutoff -->|Yes · size the next batch| batch
    cutoff -->|No| publish
    batch -->|Selection exhausted| publish
    start --> count
    publish -->|Hit child succeeded| merge
    count -->|All count tasks succeeded| merge
```

With fewer than N hits, any unopened archive can contribute. Once the table is full, an
archive stays eligible if its upper timestamp bound reaches or exceeds the Nth hit's timestamp.
The client can read the final table at hit publication. For a hit-only request, batch completion
and the cutoff follow the same rules, and the client reads the table on root success.

### Proposed batch dependency for the cutoff

Give each hit batch one regular `check_cutoff` task with **every archive search in that
batch as a predecessor**. It becomes ready only after every predecessor reports success,
including any required retries. At that point it reads the persisted hits once, applies the
timestamp cutoff and, if eligible archives remain, submits the next batch directly as a
child. Timeline tasks are siblings and have no dependency edge into this decision.

This replaces `after_batch` and the separate cutoff child used in the measured prototype.
There is little useful cutoff work to run ahead of the searches. The planner already sorted
the archive bounds, and both the Nth timestamp and the batch yield depend on the completed
writes. Keep the decision in a regular task because Spider allows regular tasks to submit
children. On the first combined batch, the dependent task also returns the CLP query ID to
`publish_hits`. If that batch exhausts the selection, it can return the ID without reading
MongoDB. A later batch that exhausts its selection needs only the archive tasks.

**Spider support.** At the pinned revision, Spider makes a task ready when its last parent
succeeds. Its graph builder derives those parents from positional output-to-input edges.
CLP's archive tasks currently return no Spider outputs, and the cutoff takes the frozen
search state as a graph input. The proposed interface would let the builder declare
predecessors independently of inputs, so `check_cutoff(search)` can keep that signature at
any batch width. Spider's input enumeration must still supply `search` to a task that has
control predecessors. A CLP-only alternative is to emit a completion token per archive and
combine tokens with fixed-arity join tasks before the cutoff. That adds tasks solely to
express ordering. [Spider graph inputs and dependencies](https://github.com/y-scope/spider/blob/56de3d7c/components/spider-core/src/task/task_graph.rs) ·
[Spider task readiness](https://github.com/y-scope/spider/blob/56de3d7c/components/spider-storage/src/cache/task.rs)

The direct dependency would save one Spider job level per continuation. It has not been
benchmarked. A decisive test would hold one archive open after its first write and let the
others finish. The cutoff must stay pending through a failed attempt, become ready only
after the retry succeeds, and never publish hits if the archive exhausts its retries.

### Ordering at a batch boundary in the measured prototype

Inside the hit child, consider a batch that still has unopened archives. Spider runs the
archive searches and the `after_batch` helper in parallel. The helper can prepare a cutoff
child immediately. The cutoff can read MongoDB only after **every regular task in that batch
has succeeded**.

```mermaid
sequenceDiagram
    participant S as Spider
    participant A as clp_s_search × batch width
    participant H as after_batch
    participant C as check_cutoff
    participant M as MongoDB
    par One search per dispatched archive
        S->>A: Run archive tasks
        A->>M: Write matching hit candidates
        A-->>S: Report each task's success after its writes
    and Batch helper
        S->>H: Run helper
        H-->>S: Report success with a prepared cutoff child
    end
    S->>C: Register cutoff job and run its task
    C->>M: Read persisted top N
    M-->>C: Hit count and Nth timestamp when full
    alt Eligible archives remain
        C-->>S: Succeed with next batch as a child
        Note over S,C: Spider runs that batch at the next depth
    else All remaining archives are too old
        C-->>S: Succeed with no child
        Note over S,C: Hit descendants finish and the hit commit can run
    end
```

The sequence shows the adaptive cutoff. If a batch already consumed the entire remaining
selection, it needs no cutoff job. The first combined hit batch still uses `after_batch`
to return the CLP query ID to `publish_hits`. A hit-only root finishes without that commit.

**Start.** `query::start_search` builds the hit and timeline child submissions from one frozen
selection. A hit-only root runs the first batch directly and finishes on root success. The
combined root gives the first hit batch a `query::publish_hits` commit. That commit covers
all later batches because they are descendants of the first.

**Search.** A batch runs one `query::clp_s_search` for each archive in its prefix. Each gets
the CLP query ID, predicate, dataset, archive UUID, and results-cache output with N and no
aggregation. The graph shares the query, output and dataset payloads across tasks. Each task
retains the execution policy chosen for its archive. Control and termination tasks allow
three retries. [Shared graph builder](components/clp-rust-libs/clp-rust-utils/src/task_io/top_n.rs)

**Continue or finish.** `query::after_batch` prepares a child containing `query::check_cutoff`
if the batch has a remaining suffix. The helper may finish before the last archive write.
Spider's regular-task completion barrier makes the cutoff runnable only after every hit task
has succeeded. The cutoff reads the persisted candidates and submits one further batch, or
returns success with no child. The helper also returns the CLP query ID to the first hit
batch's commit, even when the entire hit selection fits in one batch. That child commit has
a different Spider ID from the root recorded in SQL. [TDL tasks](components/clp-tdl-package/src/task/query/top_n.rs)

**Count and merge.** `query::count_timeline` runs the original predicate with
`--count-by-time <bucket_ms>` and no result limit. For example, one skipped hit archive
containing 8,192 older matches in a minute adds 8,192 to that bucket. Counting the N rows
retained by the hit search would lose those matches. Once both children succeed,
`query::commit_timeline` looks up the CLP query by its root Spider ID, sums per-archive
contributions by bucket timestamp, replacement-upserts up to 1,000 final buckets at a time,
and writes the timeline marker last. Archives required by both branches incur two scans.
[Count command](components/clp-tdl-package/src/task/query/search.rs) ·
[Merge and commit](components/clp-tdl-package/src/task/query/commit.rs)

## Batch selection

The coordinator sorts the frozen archive list by descending U across datasets. A serialized
`TopNSearch` carries the CLP query ID, query, remaining archive entries (dataset, UUID, bound,
execution policy), N, optional aggregation, batch width, remaining batch budget and optional
previous hit count. Each child receives the suffix after its parent's dispatched prefix.
The coordinator does not have to reconstruct this cursor when a worker retries.

### Reading the previous batch's yield

The cutoff opens the query's hit collection on the MongoDB primary with local read concern
and ensures the index `{timestamp: -1, _id: 1}`. It uses the API's event filter. Event IDs are
objects containing an integer `log_event_idx` (int or long), with no `_id.timestamp` and no
top-level `count`. The adaptive query matches these documents, sorts them by the index order,
takes up to N, and groups to obtain their count and the last timestamp. An empty group gives
count zero. This is one read over persisted hit candidates per boundary. It requires no
additional archive task and works on a hit-only job. [MongoDB cutoff query](components/clp-tdl-package/src/task/query/top_n.rs) ·
[Shared event filter](components/clp-rust-libs/clp-rust-utils/src/job_config/mod.rs)

Let C be the capped count now, P the count at the preceding boundary (initially zero), and W
the number of archives actually searched in the last batch. The worker updates the selection
and requests a width as follows.

| Observation | Decision |
| --- | --- |
| C < N and C > P | Request `ceil((N − C) × W / (C − P))`. The deficit is N − C and the observed rate is (C − P) / W distinct new rows per archive. |
| C < N and C ≤ P | Request 4 × W. An empty pilot gives no positive rate for a forecast. Fourfold growth bounds the immediate expansion. |
| C = N | Keep only the prefix with U ≥ T. Finish if it is empty. Otherwise request 2 × W from that prefix and recompute T after it finishes. |

Cap every width at the remaining eligible archive count. Carry C into the next decision.
A width estimate can waste scans or add a scheduling round. It cannot establish the cutoff.
For example, the HDFS error search found five hits in the first two archives for N = 50. It
requested 18 more, found seven more hits, then dispatched the remaining 12. The report also
records the opposite case, where widening after an empty pilot opened four unnecessary archives.
[Measured batch decisions](query-early-termination-prototype-report.md#batch-decisions)

### Fixed policy and depth budget

Fixed doubling reads only the Nth timestamp by skipping N − 1 sorted hits. If it exceeds
the maximum remaining U, the branch ends. Otherwise the next batch doubles in width without
trimming a partial suffix. An absent `previous_hit_count` in an older serialized continuation
selects this policy, so an in-flight fixed query retains its schedule after a worker upgrade.

Spider allows depth 8 with the root at zero. Alternating a hit batch with a cutoff consumes
two levels per continuation. Hit-only batches can run at depths 0, 2, 4, 6, 8. Combined hit
batches can run at 1, 3, 5, 7. At the last permitted batch, search every still-eligible
archive. This bounds the number of round trips even for a query that matches nothing.
[Batch state](components/clp-rust-libs/clp-rust-utils/src/task_io/top_n.rs) ·
[Spider depth and payload limits](https://github.com/y-scope/spider/blob/56de3d7c/components/spider-storage/src/limits.rs)

## Publication and fault tolerance

SQL owns the job outcome. MongoDB records which output a reader can consume. A hit row or
a partial histogram can exist while a task is retrying, so the presence of data alone cannot
signal completion. Each output has an explicit publication point.

| Collection | Worker writes | Publication |
| --- | --- | --- |
| `{query_id}` | Hit candidates keyed by archive and event identity. | The hit commit upserts a document whose string `_id` is `__clp_hits_ready`. This also publishes a zero-row table. |
| `{query_id}-timeline` | Per-archive bucket contributions, then merged buckets with numeric timestamp IDs. | The root commit upserts `__clp_timeline_committed` after the final bucket write. The API also requires SQL success. |

**Retried work.** A hit task can write successfully and die before reporting success to Spider.
A retry addresses the same event IDs. The cutoff sees distinct stored rows once the batch
succeeds. The timeline merge reads the per-archive records, excluding previously merged bucket
IDs and the marker. Repeating a partially completed commit replaces the same bucket totals.
A failed cutoff read is a task failure and uses the normal retry path.

**Cancellation during publication.** The hit commit locks the CLP row with
`SELECT status … FOR UPDATE`. It writes the marker only while the row is `Running`, then
commits the SQL transaction. If cancellation changes the state first, the publisher skips
the write. If MongoDB acknowledges the upsert first, the table is public even if the SQL
connection subsequently fails. The marker is safe to upsert again and survives later timeline
failure or cancellation for the normal retention period. This ordering allows readers to
reconnect without requiring a transaction across the two databases. [Publisher](components/clp-tdl-package/src/task/query/top_n.rs) ·
[Timeline reducer](components/clp-rust-libs/clp-rust-utils/src/timeline/aggregation.rs)

## API and native WebUI

A combined request uses the existing `POST /query`. For example, this output specification
requests the newest 50 rows and a one-minute histogram of all matches.

```json
{
  "query": {"datasets": ["topnhdfs"], "query_string": "message:\"* ERROR *\""},
  "output": {
    "type": "results_cache",
    "max_num_results": 50,
    "aggregation": {"type": "count_by_time", "bucket_size_millisecs": 60000}
  }
}
```

The client opens the returned results URI and its `/timeline` endpoint concurrently.
`GET /query_results/{id}?early_hits=true&sorted=true` opts into early publication for
finite combined results-cache jobs. Add `raw_docs=true` for whole event documents. The
default representation returns the message. Sorting is a separate option. Without sorting
the API uses its existing insertion-order read.

On each opt-in poll, the API reads SQL status, then accepts **either** overall success
or a hit marker on the primary. Success also covers older and flat jobs without markers.
If neither condition holds, pending and running jobs wait with the configured polling
backoff. Failure, a cancellation request, cancellation in progress, cancellation, or a
killed job ends the wait with an error. Checking publication first keeps a published table
readable through those later outcomes. Omitting `early_hits` keeps the wait for success.
The timeline endpoint requires success and its own marker. [API readiness](components/api-server/src/client/query/job.rs) ·
[Result retrieval](components/api-server/src/client/query/results.rs) · [Timeline retrieval](components/api-server/src/client/query/timeline.rs)

In native search, hit EOF completes the table and enables export when it has rows. While the
timeline is pending the UI shows “Computing timeline…” and keeps the cancel control. Both
streams must finish for the active job to show success. Timeline failure or acknowledged
cancellation preserves published rows. Completion callbacks carry the job ID so an older
stream cannot finish a newly submitted search. [Native search state](components/webui/packages/client/src/pages/SearchPage/SearchState/index.tsx)

## Configuration and rollout

`CLP_TOP_N_BATCH_SIZE` must parse as a positive `usize` to enable tree planning. Unset, zero
or invalid values select the flat path. A nonempty finite combined query is eligible even
if all archives fit in that first batch, since the hit commit can still publish early.
A hit-only query uses the tree only if another batch might be needed. An empty hit-only
selection completes directly. An empty combined selection goes through the existing empty
timeline commit.

The coordinator uses flat dispatch for selections larger than 4,096 archives.
Within that limit it reads `CLP_TOP_N_BATCH_POLICY` (default `adaptive`, alternative `fixed`).
An unrecognized policy fails planning for that candidate. It next checks the named MessagePack
encoding of the initial `TopNSearch` and falls back to flat above 1 MiB. A tree records the
selected archive count in SQL `num_tasks`. Only the eventual Spider tree can give the actual
number of dispatched tasks. [Planner](components/query-coordinator/src/job_handle/query/plan.rs)

## Open questions

1. **Can Spider recover a blocked parent on storage restart?** Coordinator-only recovery
   succeeded. At the pinned revision, storage selects ready, running, commit-ready and
   cleanup-ready jobs, and reconstructs each as a separate root. A parent in
   `BlockingOnChildren` is absent from that selection. The restart experiment failed during
   reattachment. Enabling trees by default requires recovery of such a tree and an upgrade
   test on an existing database. [Spider recovery query](https://github.com/y-scope/spider/blob/56de3d7c/components/spider-storage/src/db/mariadb/job.rs) ·
   [Tree reconstruction](https://github.com/y-scope/spider/blob/56de3d7c/components/spider-storage/src/state/runtime.rs) ·
   [Observed restart](query-early-termination-prototype-report.md#spider-storage-restart)
2. **What limit should the planner enforce on the submitted graph?** The 1 MiB check measures
   the search state. Spider also enforces encoded child sizes, combined submission sizes and
   the database's statement payload. At the pinned revision a task can submit up to 16 MiB of
   child payloads and a job can register up to 1,024 children. A deployment limit needs to account for the actual graph
   and inputs, especially the timeline child containing every selected archive.
   [Spider submission limits](https://github.com/y-scope/spider/blob/56de3d7c/components/spider-core/src/job/submission.rs)
3. **Which first width and zero-yield growth work under contention?** The benchmark exercised
   width two, fourfold growth and one query with four workers. A distribution with matches
   concentrated just beyond the pilot gave fixed doubling the lower latency. Concurrent queries
   and other archive distributions are unmeasured.
