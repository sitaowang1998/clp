# Top-N search on Spider

**Status.** Prototype on `early-termination/prototype`, based on CLP `90b89523`. The first
implementation (`261f2956`) uses Spider job trees to stop issuing archive searches and to
publish hits independently of the timeline. The second (`5ea03d00`) chooses the next batch
from the number of hits the preceding batch supplied. The current version (`91eb91cb`) uses
Spider PR #612 at `e8bbfbe5` so the cutoff can depend directly on the archive searches.
Tree planning is opt-in. [Spider PR #612](https://github.com/y-scope/spider/pull/612) ·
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
- **Spider job trees.** Workers and services use Spider `e8bbfbe5`. A regular task may
  submit children. Spider registers the children when the job's regular tasks succeed, and
  runs the job's commit after successful children finish. [Spider child registration](https://github.com/y-scope/spider/blob/e8bbfbe5/components/spider-storage/src/state/tree_committer/planned_round.rs)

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
            batches[["Hit batches<br/>Archive searches → dependent cutoff"]]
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

Spider submits one `clp_s_search` per archive in the current batch. A regular
`finish_hit_batch` task in the **same Spider job** lists those archive task indices in
`wait_for`. It receives the frozen continuation as a graph input and consumes no archive
task outputs. The timeline child searches the full selection independently.

The whole cutoff task waits. Before the archives finish, the only information it could
prepare is the ordered list of unopened archives and the previous batch's hit count. The
graph builder already puts both in the continuation. The first decision that uses new
information is the MongoDB read. Giving that task all the archive predecessors lets Spider
release it on the last success and removes a helper task and child-job submission at each
decision boundary.

```mermaid
flowchart TD
    start["start_search"]
    batch["clp_s_search<br/>One task per archive in this hit batch"]
    finish{"finish_hit_batch<br/>Could any unopened archive contribute?"}
    publish("publish_hits")
    count["count_timeline<br/>One task per selected archive"]
    merge("commit_timeline")

    start --> batch
    batch -->|Every wait_for parent succeeded| finish
    finish -->|Yes · submit next batch as child| batch
    finish -->|No · hit subtree finishes| publish
    batch -->|Final descendant batch exhausted selection| publish
    start --> count
    publish -->|Hit child succeeded| merge
    count -->|All count tasks succeeded| merge
```

The loop creates a new child job on each continuation. With fewer than N stored hits, any
unopened archive could contribute. Once N hits exist, the cutoff retains archives whose upper
bounds reach or exceed the Nth timestamp. When no eligible archive remains, the hit subtree
finishes and its commit can publish the table.

### Ordering at a batch boundary

`finish_hit_batch` starts pending even though its search-state input is already available.
Spider makes it ready when the last named predecessor succeeds. A worker can write some hits
and then fail. During a retry the predecessor is still unfinished, so the cutoff cannot read
those partial results. If the search exhausts its retries, the batch fails before its cutoff
or publication can run. [Spider graph inputs and dependencies](https://github.com/y-scope/spider/blob/e8bbfbe5/components/spider-core/src/task/task_graph.rs) ·
[Spider task readiness](https://github.com/y-scope/spider/blob/e8bbfbe5/components/spider-storage/src/cache/task.rs)

```mermaid
sequenceDiagram
    participant S as Spider
    participant A as Archive search tasks
    participant F as finish_hit_batch
    participant M as MongoDB
    S->>A: Dispatch current batch
    Note over S,F: Cutoff is pending on every archive task
    A->>M: Write hit candidates
    A-->>S: Each task reports success after its writes
    S->>F: Last predecessor succeeded, dispatch cutoff
    alt Unopened archives remain
        F->>M: Read progress in sorted hit order
        M-->>F: Return the cutoff data for this policy
        opt Eligible archives remain
            F->>S: Prepare next hit batch as a child
        end
    end
    F-->>S: Report success with CLP query ID
    Note over S,F: Spider registers any prepared child after batch success
```

**First batch.** In a combined query, `start_search` submits the first hit batch and the
timeline child. The hit batch owns the `publish_hits` commit. Its cutoff task returns the
CLP query ID as a graph output because the SQL row records the root Spider ID. Even if all
archives fit in the first batch, that task waits for their writes and supplies the ID. With
an empty suffix it skips the MongoDB progress read.

**Subsequent batches.** A cutoff with eligible archives selects the next width and prepares
one child batch directly. A later batch that exhausts the selection needs only archive
tasks. Its success propagates to the first hit batch, whose commit runs once for the entire
hit subtree. A hit-only search starts at the root and serves its table on root success.
[Batch builder](components/clp-rust-libs/clp-rust-utils/src/task_io/top_n.rs) ·
[Worker tasks](components/clp-tdl-package/src/task/query/top_n.rs)

**Count and merge.** Each `count_timeline` runs the original predicate with
`--count-by-time <bucket_ms>` and no result limit. An archive skipped by the hit cutoff can
still contribute to a time bucket. When both children succeed, `commit_timeline` resolves
the root's CLP query ID, sums per-archive contributions by timestamp, upserts final buckets
in batches of up to 1,000, then writes the timeline marker. [Count command](components/clp-tdl-package/src/task/query/search.rs) ·
[Timeline commit](components/clp-tdl-package/src/task/query/commit.rs)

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
In the original adaptive benchmark, the HDFS error search found five hits in the first two archives for N = 50. It
requested 18 more, found seven more hits, then dispatched the remaining 12. The report also
records the opposite case, where widening after an empty pilot opened four unnecessary archives.
[Measured batch decisions](query-early-termination-prototype-report.md#batch-decisions)

### Fixed policy and depth budget

Fixed doubling reads only the Nth timestamp by skipping N − 1 sorted hits. If it exceeds
the maximum remaining U, the branch ends. Otherwise the next batch doubles in width without
trimming a partial suffix. An absent `previous_hit_count` in an older serialized continuation
selects this policy, so an in-flight fixed query retains its schedule after a worker upgrade.

Spider allows depth 8 with the root at zero. The cutoff runs inside its batch, so each new
batch consumes one level. A hit-only tree can use nine batches at depths 0 through 8. A
combined query can use eight at depths 1 through 8. At the last permitted batch, search every
still-eligible archive. This bounds the number of round trips even for a query that matches nothing.
[Batch state](components/clp-rust-libs/clp-rust-utils/src/task_io/top_n.rs) ·
[Spider depth and payload limits](https://github.com/y-scope/spider/blob/e8bbfbe5/components/spider-storage/src/limits.rs)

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

Tree planning is opt-in because Spider at `e8bbfbe5` can refuse to start when the
database contains an active child from a combined query. The cutoff dependency handles
task ordering while Spider is running. Recovering the same tree after a storage restart
requires separate Spider support. [Restart experiment](query-early-termination-prototype-report.md#storage-restart-with-an-active-child)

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

Deploy a matching Spider storage service, scheduler, execution managers and CLP task package
before enabling the control-edge planner. The wire schema version for task graphs is unchanged
and the new field is omitted for an empty dependency list. Older readers cannot enforce
a dependency they do not recognize. New workers retain the historical `after_batch` and
`check_cutoff` entry points for already-submitted graphs. Serialized continuations retain
their remaining batch budget. [Spider PR #612](https://github.com/y-scope/spider/pull/612)

## Open questions

1. **How should Spider recover an active job tree?** Its current recovery routine rebuilds root-only
   trees. It must reconstruct the blocked parent and its active children before the coordinator
   can reattach. A storage restart during a live query and an upgrade using a pre-existing
   database are distinct rollout checks. [Current recovery implementation](https://github.com/y-scope/spider/blob/e8bbfbe5/components/spider-storage/src/state/runtime.rs) ·
   [Restart experiments on the original build](query-early-termination-prototype-report.md#spider-storage-restart)
2. **What limit should the planner enforce on the submitted graph?** The 1 MiB check measures
   the search state. Spider also enforces encoded child sizes, combined submission sizes and
   the database's statement payload. At the pinned revision a task can submit up to 16 MiB of
   child payloads and a job can register up to 1,024 children. A deployment limit needs to account for the actual graph
   and inputs, especially the timeline child containing every selected archive.
   [Spider submission limits](https://github.com/y-scope/spider/blob/e8bbfbe5/components/spider-core/src/job/submission.rs)
3. **Which first width and zero-yield growth work under contention?** The benchmark exercised
   width two, fourfold growth and one query with four workers. A distribution with matches
   concentrated just beyond the pilot gave fixed doubling the lower latency. Concurrent queries
   and other archive distributions are unmeasured.
