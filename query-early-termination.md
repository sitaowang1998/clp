# Early termination for top-N search

**Status.** Implemented on `early-termination/prototype`, starting from CLP `90b89523`,
with Spider `56de3d7c`. CLP `261f2956` adds batched search and early hit publication.
`5ea03d00` adds adaptive batch sizing. Tree planning is opt-in. Restarting Spider storage
with a blocked parent is an open rollout issue. [Prototype report](query-early-termination-prototype-report.md)

## Background and scope

A finite results-cache query can request two outputs under one CLP query ID. The table contains
up to N matching events. The timeline counts **every** matching event in each time bucket.
On the flat Spider path, the coordinator selects archives and submits one regular task per archive.
For a combined query each task runs two `clp-s` commands, a limited search for hits and an
unlimited count by time. The root commit merges the buckets. The client waits for SQL success
before it can read either output. A slow count therefore delays a table even when all its rows
have already been found. [Archive selection](components/query-coordinator/src/job_handle/query/archive_selector.rs) ·
[Archive commands](components/clp-tdl-package/src/task/query/search.rs)

The design gives the two outputs separate completion conditions. Search archives in descending
order of their latest possible event timestamp. Once N hits exist, the Nth timestamp determines
which unopened archives can still contribute a row. Count every selected archive in parallel
with the hit search. Publish the table as soon as its membership is final, including a table
with fewer than N rows after exhausting the selection. Publish the timeline once all counts
have succeeded. The client can read both through the existing query ID.

The scope is finite, results-cache search on the Rust/Spider path, with optional count-by-time
aggregation. The reference for correctness is exhaustive CLP search on the same immutable
archives, with the same N and sort order. The per-archive `clp-s` limit matters here. If more
than N events in a single archive tie at its boundary, the core chooses which local candidates
to write. The API orders the stored candidates by timestamp descending, then MongoDB `_id`
ascending. [Search worker](components/clp-tdl-package/src/task/query/search.rs) ·
[Sorted retrieval](components/api-server/src/client/query/results.rs)

## Archive selection and plan choice

The coordinator applies the existing inclusive time-range overlap predicates within each requested
dataset and computes the retention cutoff from job creation time. An archive with end timestamp
zero is exempt from the retention predicate. For the tree it freezes the dataset, archive UUID,
execution policy and timestamp bound for each selected archive. It sorts the combined list by
descending `max(end_timestamp, 0)`. A record without a timestamp can be emitted at zero even
when every timestamp recorded in the archive metadata is negative. Using the raw end timestamp
could discard an archive containing a winning row. The bound is applied **after** archive selection.
[Selector](components/query-coordinator/src/job_handle/query/archive_selector.rs) ·
[Core timestamp fallback](components/core/src/clp_s/SchemaReader.hpp) ·
[Two-dataset regression](tools/scripts/top-n-benchmark/results/timestamp-bounds.json)

`CLP_TOP_N_BATCH_SIZE` on the coordinator enables the tree when it parses as a positive
`usize`. Its value is the first batch width. The planner makes the following choices. [Planner](components/query-coordinator/src/job_handle/query/plan.rs)

| Selected inputs and request | Execution |
| --- | --- |
| No archives, hits only | Complete without submitting a Spider graph. |
| No archives, timeline requested | Submit the flat graph so its commit publishes the empty timeline. |
| Width missing, zero or unparseable, or output outside finite results-cache search | Use the existing plan. |
| Hit-only selection fits in the first batch | Use the flat graph. All required hit work already fits in one submission. |
| Finite combined query with at least one archive | Use the tree even if one hit batch suffices. The hit and timeline branches can finish independently. |
| Finite hit-only selection larger than the first batch | Start the first hit batch at the root. |
| More than 4,096 archives or serialized search state over 1 MiB | Use the flat graph. The size check uses named MessagePack encoding of the initial search state. |

For a tree candidate within the archive-count limit, the coordinator reads
`CLP_TOP_N_BATCH_POLICY` before checking the encoded size. An unset value or `adaptive` selects
the adaptive policy. `fixed` selects doubling. An unrecognized value fails planning for that
candidate. The coordinator persists the Spider root ID for monitoring and cancellation. For a
tree, SQL `num_tasks` records the number of selected archives. The number of actual tasks
depends on the later cutoffs.

## Spider execution

A hit-only root executes the first batch directly. A combined root runs
`query::start_search`, which prepares two child jobs over the frozen selection. Each child
can run as soon as Spider registers it. The root waits for both before its commit task runs.

```mermaid
flowchart TD
    Start["Combined root starts both children"] --> Hits["Search one hit batch"]
    Start --> Count["Count all selected archives"]
    Hits --> Check{"Can an unopened archive still contribute?"}
    Check -->|Yes| Hits
    Check -->|No| Publish["Hit child publishes the table"]
    Publish --> Commit["Root merges and publishes the timeline"]
    Count --> Commit
```

| Job | Regular tasks | Completion |
| --- | --- | --- |
| Hit batch | One `query::clp_s_search` per dispatched archive, with the query's N as its local hit limit and no aggregation. `query::after_batch` carries the remaining selection when a continuation or a publication output is needed. | Wait for the archive writes and any descendants. On the first combined hit batch, run `query::publish_hits` as its commit. |
| Cutoff | `query::check_cutoff` reads persisted hits and determines the next batch. | Submit the next hit batch as a child if eligible archives remain. Otherwise succeed with no child. |
| Timeline child | One `query::count_timeline` for **each originally selected archive**. Each runs `clp-s` with `--count-by-time` at the requested bucket width. | Wait for every archive's bucket writes. |
| Combined root | `query::start_search` submits the two children. | `query::commit_timeline` merges the archive contributions and publishes the histogram. |

`after_batch` can run before the archive tasks. It prepares a cutoff child, which Spider
registers only after **all regular tasks in the batch succeed**. This is the boundary that
makes it safe for the cutoff to inspect MongoDB. The helper also returns the CLP query ID
to the hit commit, which runs under a child Spider ID. Ending a hit branch by returning
success with no child leaves its timeline sibling running. Explicit cancellation still targets
the root. [Graph construction](components/clp-rust-libs/clp-rust-utils/src/task_io/top_n.rs) ·
[Task implementations](components/clp-tdl-package/src/task/query/top_n.rs) ·
[Spider child registration](https://github.com/y-scope/spider/blob/56de3d7c/components/spider-storage/src/state/tree_committer/planned_round.rs)

A timeline needs the count tasks because an archive too old for the table can still contain
matches for any bucket in its time range. The N rows retained per archive cannot reconstruct
those totals. An archive dispatched to both branches incurs two searches. An archive excluded
by the hit cutoff incurs only the count search. A hit-only query has no count tasks. Batch
sizing obtains its hit count from the rows already stored in MongoDB.

## Cutoff and batch sizing

After a successful batch, if archives remain, the cutoff task opens the query's hit collection
on the MongoDB primary with local read concern and ensures an index on `{timestamp: -1, _id: 1}`.
The cutoff and results API share the event filter. It requires an object ID with an integer
`log_event_idx` (BSON int or long), no `_id.timestamp` and no top-level `count`. This excludes
markers and bucket records. Adaptive cutoff matches those documents, sorts by the index order,
limits to N, then groups to obtain the count and last timestamp. An empty result gives count
zero. A read failure fails the cutoff task and is subject to retry. [Cutoff query](components/clp-tdl-package/src/task/query/top_n.rs) ·
[Event filter](components/clp-rust-libs/clp-rust-utils/src/job_config/mod.rs)

At N rows, let T be the timestamp of the last sorted row. Additional rows can only maintain or
raise the Nth timestamp. An unopened archive with upper bound below T cannot enter the table.
An archive with upper bound **equal to T** must still be searched because an event ID can win
the tie. Since the selection is sorted by bound, all archives provably too old form a suffix.
With fewer than N rows, even the oldest eligible archive can supply a row.

At each boundary, C is the current capped count, P is the preceding capped count (initially
zero), and W is the number of archives actually dispatched in the completed batch. The adaptive
policy applies the following rules in order.

| Observation | Remaining selection and next width |
| --- | --- |
| C = N | Discard the suffix whose upper bounds are strictly below T. Finish if the eligible prefix is empty. Otherwise request 2 × W archives from that prefix. |
| C < N and C > P | Request `ceil((N − C) × W / (C − P))` archives. This uses the last batch's number of new persisted hits per archive. |
| C < N and no count increase | Request 4 × W archives. There is no positive rate from which to estimate a width. |
| Any next batch | Cap the width at the remaining eligible count. At the final permitted depth, dispatch the entire eligible selection. Carry C into the continuation. |

For the measured HDFS top-50 error query, the first two archives produced five hits.
Filling the remaining 45 at 2.5 hits per archive predicted a second batch of 18. That batch
produced only seven new hits, so the next batch consumed the remaining 12 archives. The
estimate determines how much to dispatch. Only exhaustion or the timestamp bound proves
completion. A batch already dispatched runs to completion even if its first archive contains
all the required hits. [Batch measurements](query-early-termination-prototype-report.md#batch-decisions)

The fixed policy reads the Nth timestamp by skipping N − 1 sorted rows. It stops if that
timestamp exceeds the **highest** remaining bound. Otherwise it doubles the width, retains
the entire selection, and uses the same final-depth rule. Spider's depth limit of eight allows
five hit batches with a hit-only root or four under a combined root because each intermediate
cutoff consumes a level. The serialized continuation carries the remaining archives, query ID
and query, limit, aggregation, width, remaining batch budget and optional previous count.
An older continuation without that last field resumes with fixed doubling. [Continuation and sizing](components/clp-rust-libs/clp-rust-utils/src/task_io/top_n.rs)

## Publication and client behavior

Hit tasks write to the collection named by the decimal CLP query ID. Stable archive and event
IDs let a retry write the same row without increasing the hit count. On successful completion
of the combined hit subtree, `publish_hits` locks the SQL `query_jobs` row with
`SELECT … FOR UPDATE`. If its status is `Running`, it upserts the string ID `__clp_hits_ready`
in the hit collection and then commits the SQL transaction. A cancellation request taking the
row lock first prevents publication. Once MongoDB acknowledges the marker, readers can observe
it even if the SQL transaction later fails. Retrying the upsert is safe. The same marker
publishes a zero-row table. Storing it alongside the hits avoids a SQL schema migration.
[Publication task](components/clp-tdl-package/src/task/query/top_n.rs)

The root commit looks up the CLP query ID by its Spider root ID. It reads per-archive buckets
in `{id}-timeline` on the primary with local read concern, validates and sums contributions
by timestamp, then replacement-upserts the final buckets in batches of up to 1,000. Numeric
final bucket IDs are distinct from the per-archive IDs. The last write upserts the string ID
`__clp_timeline_committed`. Repeating the merge reads the original contributions and replaces
the same final buckets. A timeline reader requires both overall success and the timeline marker.
[Timeline commit](components/clp-tdl-package/src/task/query/commit.rs) ·
[Timeline reader](components/api-server/src/client/query/timeline.rs)

For example, this `POST /query` requests the 50 newest HDFS errors and the number of errors
in each minute. Both outputs refer to the same selection.

```json
{
  "query": {
    "datasets": ["topnhdfs"],
    "query_string": "message:\"* ERROR *\""
  },
  "output": {
    "type": "results_cache",
    "max_num_results": 50,
    "aggregation": {"type": "count_by_time", "bucket_size_millisecs": 60000}
  }
}
```

The submission response supplies `query_results_uri`. The client can read both streams concurrently. `GET /query_results/{id}?early_hits=true&sorted=true` requests the
final ordered table. `raw_docs=true` returns full event documents. The default representation
returns messages. `sorted=false` uses the existing insertion-order retrieval.
`GET /query_results/{id}/timeline` reads the final histogram.

| SQL state and hit marker | Opt-in hit request on a finite combined query | Default hit request |
| --- | --- | --- |
| Pending or running, marker absent | Wait and poll again. | Wait. |
| Running, marker present | Serve the final rows, including an empty stream for zero matches. | Wait. |
| Cancellation requested, cancelling, cancelled, failed or killed | Serve the rows if the marker exists. Otherwise report the unsuccessful query. | Report the unsuccessful query. |
| Succeeded | Serve the results. This also covers older jobs and flat plans without a marker. | Serve the results. |

The native WebUI opts in and tracks the two responses independently. After hit EOF it displays
the table, reports “Computing timeline…” while the timeline is pending, and keeps cancellation
available. A later timeline failure or cancellation leaves the published table visible. A
client reconnecting during normal result retention can read the same sorted rows.
[Readiness polling](components/api-server/src/client/query/job.rs) ·
[Result retrieval](components/api-server/src/client/query/results.rs) ·
[Recorded browser checks](tools/scripts/top-n-benchmark/results/browser-readiness.json)

## Open issues

**Spider recovery.** A coordinator-only restart can reattach to a running root. At the pinned
Spider revision, storage recovery reconstructs jobs as separate roots and its recovery query omits
parents in `BlockingOnChildren`. In both prototype restart tests, storage failed to find the
blocked root after restart and CLP marked the query failed. A successful blocked-root recovery
and an upgrade test using an existing Spider database are prerequisites for enabling the tree
by default. [Recovery implementation](https://github.com/y-scope/spider/blob/56de3d7c/components/spider-storage/src/state/runtime.rs) ·
[Recovery SQL](https://github.com/y-scope/spider/blob/56de3d7c/components/spider-storage/src/db/mariadb/job.rs) ·
[Restart trial](tools/scripts/top-n-benchmark/results/adaptive-storage-restart.json)

**Plan size and scan cost.** The 1 MiB guard measures the frozen input. A production guard needs
to account for the encoded child graphs and the database statement limit as well. The two-command
worker also leaves room for a core search that collects hits and bucket counts in one pass on
archives needed by both branches. The measurements cover the current two-command implementation.
[Spider limits](https://github.com/y-scope/spider/blob/56de3d7c/components/spider-storage/src/limits.rs)
