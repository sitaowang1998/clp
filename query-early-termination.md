# Top-N search with a Spider job tree

A query for the newest 50 errors and a minute-by-minute count has two different completion
conditions. Once CLP has found 50 errors from today, an archive from last week cannot put
another row in the table. It can still add counts to the histogram. CLP can finish the table,
let the user read it, and continue computing the histogram under the same query ID.

This design applies to finite results-cache searches on the Spider backend. The prototype is on
`early-termination/prototype`. It uses Spider’s task completion dependencies and job commits.
Tree planning is opt-in while active-child recovery is unresolved. [Prototype report](query-early-termination-prototype-report.md) · [Spider PR #612](https://github.com/y-scope/spider/pull/612)

## What the client can rely on

For `sorted=true`, the table contains the same ordered rows as an exhaustive finite search of
the selected archives. A published table is final, including when it has zero rows. The
count-by-time result includes every match in every selected archive. There is one submission,
one cancellation target and one terminal job status. A finished table can therefore coexist
with a running, failed or cancelled query.

This contract assumes that retries search the same immutable archives with the same predicate
and time range. The coordinator freezes the selected inputs at submission. Unlimited searches,
file and network output, extraction and the Celery scheduler use their own execution paths.
The scope of the change is the coordinator’s choice of work, its Spider task graphs and the
point at which a buffered reader may open its cursor. Reuse CLP’s archive selector, single-archive
search command, count-by-time command and timeline reducer. This keeps the meaning of a match
and the identity of an event the same for a flat search and a tree search.

## When is it safe to skip an archive?

Suppose the user asks for two rows. The best candidates seen so far have timestamps 120 and
100. An unopened archive ending at 99 cannot displace either row. An archive ending at 100
could supply a different event that wins the tie for second place. It must still be searched.

In general, let **T** be the timestamp of the Nth stored hit in the API’s sort order
(`timestamp` descending, then `_id` ascending). More hits can only maintain or raise T. Let
**U** be an upper bound on every timestamp an unopened archive could emit. The hit search
can skip that archive as soon as **U < T**. With fewer than N candidates there is no T,
so even an empty query result requires exhausting the selection.
The comparison is against the candidates that exhaustive `clp-s` would actually retain. At
an archive-local tie, the core replaces a retained hit only for a strictly newer timestamp.
[Archive-local top-N selection](components/core/src/clp_s/OutputHandlerImpl.cpp)

Compute `U = max(archive.end_timestamp, 0)` **after** applying dataset,
time-range and retention filters. The clamp matters when an archive has negative explicit
timestamps and a record with no timestamp. Its metadata end can be negative while `clp-s`
returns that record at zero. An archive with metadata end −20,000 ms can therefore displace
a hit at −5,000 ms. The regression fixture exercises this case across two datasets.
[Archive selection](components/query-coordinator/src/job_handle/query/archive_selector.rs) · [Timestamp fixture](tools/scripts/top-n-benchmark/results/timestamp-bounds.json)

## One query, two completion points

The coordinator submits one root job to Spider and records its ID in the CLP query row. For a
combined query the root’s `start_search` task prepares two children. The hit child works through
archives in descending upper-bound order. The timeline child runs `count_timeline` once per
selected archive with the same predicate, the requested bucket width and no hit limit. Giving
each archive a count task lets the timeline include matches beyond the top N and matches from
archives that the hit child never opens.

```mermaid
flowchart TD
    subgraph root["Combined query · one Spider root"]
        start["start_search"]
        subgraph hit["Hit child"]
            batches[["Search hit batches"]]
            publish("publish_hits")
            batches -->|Hit searches and descendants succeed| publish
        end
        subgraph timeline["Timeline child"]
            counts["count_timeline · one task per selected archive"]
        end
        merge("commit_timeline")
        start --> batches
        start --> counts
        publish -->|Hit child succeeds| merge
        counts -->|Timeline child succeeds| merge
    end
    publish -.->|Hit marker| table["Client can read the final table"]
    merge -.->|Timeline marker and SQL success| histogram["Client can read the histogram"]
```

Rounded nodes are Spider commit tasks. A commit runs after its job’s regular tasks and child
jobs succeed. This gives the two commits different scopes. A slow count cannot hold up
`publish_hits`. If counting finishes first, the root still waits for the hit child before
merging and publishing the timeline. A hit-only query starts directly at the first hit batch
and serves results on root success. [Graph construction](components/clp-rust-libs/clp-rust-utils/src/task_io/top_n.rs) · [Spider child registration](https://github.com/y-scope/spider/blob/e8bbfbe5/components/spider-storage/src/state/tree_committer/planned_round.rs)

## From a query request to a root job

Use the CLP query ID from the SQL submission throughout planning. Deduplicate and validate
the requested datasets, then select archives in each dataset whose time range overlaps the
query inclusively. Apply each time bound only if supplied. When retention is configured,
keep archives whose end is at or after the cutoff derived from the **job creation time**, as
well as archives with end zero. Keep each selected archive’s dataset, UUID, end timestamp
and execution policy (timeouts derived from uncompressed size and the configured retry
limit). A child receives these inputs from its parent. Looking the archives up again during
a retry could change the population covered by the cutoff or the histogram.
[Archive selector](components/query-coordinator/src/job_handle/query/archive_selector.rs)

Make the dispatch decision in this order. Here A is the selected archive count and W is the
coordinator’s positive integer `CLP_TOP_N_BATCH_SIZE`.

| After selection | What the coordinator submits |
| --- | --- |
| A = 0 | With hits alone, complete successfully without submitting to Spider. With a timeline, submit the timeline commit as the sole regular task so it publishes an empty histogram. |
| No finite results-cache limit, missing/invalid/zero W, A > 4,096, or hit-only with A ≤ W | Use the flat planner. A nonempty combined query can use a tree even when A ≤ W, because its hit commit can finish ahead of the counts. |
| Otherwise | Build the ordered search state described below. `CLP_TOP_N_BATCH_POLICY` selects `adaptive` (also the default) or `fixed`. Any other value fails planning. Measure the named-field MessagePack encoding of that state. Above 1 MiB use the flat planner. A serialization error fails planning. Otherwise submit the tree. |

Register the root through the existing job lifecycle. In one SQL transaction, lock the
pending query row, set it to Running, store the root ID in `query_jobs.spider_id` and
record A in `num_tasks` for a tree. Then start the Spider job. That count describes the
selection, including archives later skipped for hits. Cancellation and coordinator recovery
use this one root ID. If recording the running job fails after registration, the coordinator
attempts to cancel the registered root. [Planner](components/query-coordinator/src/job_handle/query/plan.rs) · [Job lifecycle](components/query-coordinator/src/job_handle/lifecycle.rs)

## Inside a hit batch

The coordinator and worker share one serializable value, `TopNSearch`. It contains the CLP
job ID (signed 32-bit), the complete `SearchQuery` (datasets, expression, time range and
case option), positive 32-bit limit N, optional count-by-time aggregation, and a vector of
`(dataset, UUID, upper_bound, execution_policy)` sorted by descending upper bound. Equal
bounds may be processed in either order because every archive tied with the cutoff stays
eligible. Three fields govern how the receiver interprets that vector.

| Field | Initial value | Meaning when building a hit graph |
| --- | --- | --- |
| `batch_size` | W | Requested number of archives to take from the front. |
| `batches_left` | 9 for hits alone, 8 for combined | Includes this batch. At one, take the whole eligible vector. Otherwise take the smaller of `batch_size` and the vector length. |
| `previous_hit_count` | 0 for adaptive, absent for fixed | A present value is the number of distinct hits, capped at N, at the preceding boundary. Its presence selects adaptive sizing throughout this tree. |

```mermaid
flowchart TD
    input["Frozen selection and batch state"] --> search["Dispatch clp_s_search for each archive in the batch"]
    input -.->|Continuation is a graph input| finish["finish_hit_batch"]
    search -->|Every archive in wait_for succeeds| finish
    search -->|Final descendant batch has no cutoff| done["All required hit searches complete"]
    finish -->|No unopened archives| done
    finish -->|Unopened archives remain| read["Read candidates on the MongoDB primary"]
    read --> decide{"Can an unopened archive contribute?"}
    decide -->|Yes| child["Submit eligible prefix as next child batch"]
    child --> input
    decide -->|No| done
```

Every archive search in the batch writes its candidates to MongoDB. Spider’s `wait_for` lists
all those task indices on `finish_hit_batch`. The ordered suffix is already available as a
graph input. The only new information the decision needs is the result of the searches, so
the whole cutoff task waits for the last success. A worker may write its hits and then fail.
Spider keeps the cutoff pending throughout a retry. Exhausting retries fails the batch before
it can publish or submit more work. [Worker implementation](components/clp-tdl-package/src/task/query/top_n.rs) · [Spider task dependencies](https://github.com/y-scope/spider/blob/e8bbfbe5/components/spider-core/src/task/task_graph.rs)

In a combined query the first batch also supplies the CLP query ID to its commit. Even when
all archives fit in that batch, its finish task waits for them and returns the ID, skipping
the MongoDB read because its suffix is empty. A descendant batch that consumes the last
archive needs only its searches. Success propagates back to the first batch, which publishes
one table for the whole hit subtree. Spider registers a prepared child only after the
submitting job’s regular tasks succeed, so a failed task attempt cannot release the next batch.

### Wiring the tasks

Register the following functions in Spider’s `clp` task package. The distinction between a
regular task’s return value and a job’s commit input matters here. SQL maps the **root**
Spider ID to the CLP query. Looking up the hit child’s Spider ID in SQL would therefore
prevent that child from publishing.

| Function | Inputs, outputs and work |
| --- | --- |
| `query::start_search` | Regular task in the combined root. Takes the full `TopNSearch`, prepares the first hit graph with publication enabled and the timeline graph with the full selection. Returns no value. |
| `query::clp_s_search` | One regular task per hit archive, with positional inputs `(CLP job ID, SearchQuery, dataset, archive UUID, QueryOutput)`. Results-cache output specifies N and no aggregation. Run the archive search with `--max-num-results N`. Success means the command completed its writes. Returns no value. |
| `query::count_timeline` | Same five positional inputs, with count-by-time in the output. Run only the count command with `--count-by-time <bucket width in ms>`. Omit the hit limit from the command. Returns no value. |
| `query::finish_hit_batch` | Append after the H archive searches with `wait_for = [0, …, H−1]`. Its sole input is the continuation supplied by the graph builder. Read the cutoff when the suffix is nonempty, prepare at most one child, and return the CLP job ID as a signed 32-bit graph output. Include this task whenever a suffix remains or this graph has the hit commit. |
| `query::publish_hits` | Commit on the first hit child of a combined root only. Decode the single MessagePack CLP job ID from that graph’s outputs and publish under the SQL lock described below. |
| `query::commit_timeline` | Commit on the combined root. Resolve the CLP query ID using the root’s Spider ID and merge the contributions for that query. |

Archive tasks use the frozen per-archive execution policies. Control and commit tasks use
Spider’s default execution policy with three retries. The graph builder shares the job ID,
query and output payload across archive tasks and the dataset payload within each dataset.
Each archive supplies its own UUID. [Graph builder and descriptors](components/clp-rust-libs/clp-rust-utils/src/task_io/top_n.rs) · [Archive commands](components/clp-tdl-package/src/task/query/search.rs)

## Choosing the next batch

Batch width determines how much work CLP commits to between cutoff checks. A narrow batch
can avoid opening competitive-looking archives if its first few searches raise T. On a
sparse query the same width can leave workers idle while Spider schedules successive jobs.
The current build supports two policies. Both begin with the configured width and both use
the same strict timestamp rule.

**Fixed doubling** reads the Nth timestamp by skipping N − 1 sorted candidates. It stops if
that timestamp is newer than the largest remaining bound. Otherwise it doubles the width
and dispatches the next prefix. This policy checks whether the *whole* remaining suffix can
be skipped. The benchmark also holds the width constant to measure the effect of doubling on the
same task graph. [Four-policy comparison](query-early-termination-prototype-report.md#batch-decisions)

**Adaptive batching** reads up to N candidates using the index `{timestamp: -1, _id: 1}`.
At a boundary with unopened archives, one MongoDB aggregation returns the capped count and
the last timestamp. A hit-only query can therefore estimate its next width using just the
candidates it has already written. The per-archive count commands are needed only when the
user requests a histogram. The cutoff and the API use the same event filter, so markers and count documents
cannot enter the estimate. Let C be the count now, P the count at the preceding boundary (initially zero),
and H the number of archives just searched. Create the sort index before the first cutoff read.
Run the match, sort, limit and group on the primary with local read concern so acknowledged
candidate writes are visible. An empty aggregation yields C = 0. A last timestamp becomes
T only when C = N. A read or index error fails the task and goes through Spider’s retry policy.
[Hit statistics and cutoff](components/clp-tdl-package/src/task/query/top_n.rs) · [Shared result filter](components/clp-rust-libs/clp-rust-utils/src/job_config/mod.rs)

| What the completed batch establishes | Next submission |
| --- | --- |
| Under N, with new hits (C > P) | Request `ceil((N − C) × H / (C − P))` archives. This covers the deficit at the observed rate of new distinct hits per archive. |
| Under N, with no increase | Request 4 × H. A zero yield gives no rate to extrapolate. |
| At N | Drop the suffix with U < T. Stop if nothing remains. Otherwise request 2 × H from the eligible prefix. |

The handoff happens in two steps. **When building the graph**, remove exactly the H
dispatched archives from the continuation and decrement `batches_left` once. For fixed
doubling, put twice the requested width into the continuation now. For adaptive, store H
and carry P through unchanged. **When the cutoff runs**, use that state and the completed
searches to make the decision above. Adaptive writes C to `previous_hit_count` and caps
its new width at the eligible length before preparing the child. Use saturating growth and
wide integer ceiling division so an overflow cannot produce a smaller batch. At Spider’s
last permitted depth the graph builder takes the entire eligible remainder regardless of
the forecast. [Width and depth rules](components/clp-rust-libs/clp-rust-utils/src/task_io/top_n.rs)

For a small end-to-end example, take N = 3, W = 2 and five archive bounds
`[130, 110, 100, 100, 99]`. Suppose the first two archives yield one hit each, at 120 and
100. Adaptive sees C = 2, P = 0 and H = 2, so it requests one archive. The third archive
yields another hit at 100. Now T = 100. The fifth archive can be dropped, but the fourth
must run because its bound equals T. If it also yields a hit at 100, the sorted table
contains the 120 hit and the two smallest event IDs among the three tied candidates.
The expected hit batch sizes are `[2, 1, 1]`. For a combined query all five archives
contribute to the timeline, including any matches in the archive ending at 99.

## Publication, reads and cancellation

MariaDB records the outcome of the query. MongoDB records when each output can be consumed.
A hit document alone proves only that a worker wrote a candidate. A readiness marker also
works for the important case in which the final table is empty.

**Hit table.** Each search inserts at most N candidates into the collection named by the
decimal CLP query ID. The BSON document has embedded `_id: {archive_id, log_event_idx}`
in that field order, with `timestamp` (signed milliseconds), `dataset`, `message` and
`orig_file_path` at the top level. The hit commit upserts `{_id: "__clp_hits_ready"}` in
the same collection. Use the same event filter for cutoff and retrieval. It requires a
BSON document in `_id`, BSON int or long in `_id.log_event_idx`, and the absence of both
`_id.timestamp` and top-level `count`. [Event writer](components/core/src/clp_s/OutputHandlerImpl.cpp) · [Event filter](components/clp-rust-libs/clp-rust-utils/src/job_config/mod.rs)

**Histogram.** Each count task upserts its contributions in `{query_id}-timeline` under
`_id: {dataset, archive_id, timestamp}` with a top-level `count`. On the primary with
local read concern, the root groups contributions by bucket timestamp, sums the counts
and validates integer timestamps and nonnegative integer counts. It upserts final documents
`{_id: bucket_timestamp, count: total}` in groups of up to 1,000. After the last acknowledged
write it upserts `{_id: "__clp_timeline_committed"}`, including for an empty histogram.
After SQL success, the timeline reader requires this marker and streams only numeric
bucket IDs, in ascending order. A missing marker is an error. [Contribution writer](components/core/src/clp_s/AggregationSink.cpp) · [Bucket merge](components/clp-rust-libs/clp-rust-utils/src/timeline/aggregation.rs) · [Timeline reader](components/api-server/src/client/query/timeline.rs)

A retried search inserts the same event IDs. The core accepts duplicate-key errors from
that retry and propagates other write errors. A retried timeline commit reads only
per-archive contributions and replaces the same final buckets. The hit commit locks the
query row with `SELECT … FOR UPDATE` and publishes only while it is running. If cancellation
wins the lock, the new table stays private. If publication wins, a client can reread the
table even after a subsequent timeline failure or cancellation. Hold the SQL row lock
through the acknowledged MongoDB upsert, then commit the SQL transaction. For any status
other than Running, release the lock without writing a marker. Publication leaves SQL
status alone. The coordinator records the overall outcome after observing the root.
[Hit publisher](components/clp-tdl-package/src/task/query/top_n.rs) · [Timeline commit](components/clp-tdl-package/src/task/query/commit.rs)

For example, the native client can request the newest 50 HDFS errors and one-minute counts
with a single `POST /query`.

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

For a combined request the client opens the returned results URI
with `?early_hits=true&sorted=true` and the corresponding `/timeline` URI concurrently.
The API enables the early wait only for finite results-cache output with an aggregation.
It works for either dispatch plan. On each poll, read SQL status first. Succeeded releases
the reader immediately, which also covers flat jobs with no hit marker. For every other
status, look up the hit marker on the MongoDB primary with local read concern. If it
exists, release the reader. If it is absent, Pending and Running retry with the configured
polling backoff. Failed, CancelRequested, Cancelling, Cancelled and Killed return a query
failure. Testing the marker before rejecting a cancellation is what makes a published table
rereadable. Without the opt-in, use the ordinary SQL-success wait.

Use the same primary/local collection for the early hit cursor. Apply the event filter
and limit to N. With `sorted=true` sort by descending timestamp and ascending BSON `_id`
before taking N. With sorting off, the cursor uses MongoDB’s unspecified order and has
no newest-N guarantee. Publication makes the existing candidates readable in place. The native WebUI tracks hit and timeline EOF independently
for the active query ID and ignores EOF from a superseded query. Hit EOF enables export
of a nonempty table, both EOFs finish a successful search, and a user can still cancel
the shared job while the timeline is running. [Results API](components/api-server/src/client/query/results.rs) · [Readiness check](components/api-server/src/client/query/job.rs) · [Native search state](components/webui/packages/client/src/pages/SearchPage/SearchState/index.tsx)

## Verifying an implementation

Use an exhaustive search of the same immutable selection as the oracle. Compare the
ordered pairs of event identity and timestamp at hit EOF, and the ordered pairs of bucket
timestamp and count at timeline EOF. Matching row counts alone would miss the wrong winner
at a tie. Inspect Spider’s persisted graphs as well. Equal output from a flat scan cannot
establish that the cutoff skipped any work. [Benchmark driver](tools/scripts/top-n-benchmark/http_benchmark.py)

| Exercise | Observable result |
| --- | --- |
| Run the five-archive example above with adaptive batching. Repeat with zero matching events. | The example searches four archives for hits and five for counts. With zero matches every archive is searched for both outputs, and hit EOF still occurs after publication. |
| Leave only one batch of depth and more eligible archives than the forecast width. | One final batch searches them all. No further child is submitted. |
| Hold one archive task after MongoDB acknowledges its writes. Then retry it, or exhaust retries. | During the hold, the cutoff stays pending and no successor or marker appears. A successful retry leaves distinct event counts unchanged. Exhausted retries fail the unpublished hit stream. |
| Hold a count after the hit branch completes. Fetch the table, then cancel the query or fail the count. Repeat with cancellation before hit publication. | In the first case the table is final and rereadable and the timeline fails. In the second case an early reader receives an error even if candidates are visible in MongoDB. |
| Select across datasets, including an archive with negative explicit timestamps and a missing timestamp. | Pruning with U clamped at zero yields the same ordered events and full histogram as exhaustive search. |

The [cutoff dependency test](tools/scripts/top-n-benchmark/check_cutoff_dependency.py),
[publication tests](tools/scripts/top-n-benchmark/check_publication.py) and
[timestamp-bound fixture](tools/scripts/top-n-benchmark/verify_timestamp_bounds.py)
exercise these boundaries against the service.

## Deployment and recovery

The 1 MiB planning check measures the search state. Spider also limits encoded children
and aggregate submissions. Large selections and concurrent queries need further measurement.
[Spider submission limits](https://github.com/y-scope/spider/blob/e8bbfbe5/components/spider-core/src/job/submission.rs)

Pin the coordinator’s Spider crates, worker package and deployed Spider services to a
revision supporting `wait_for` (the prototype uses `e8bbfbe5`). On coordinator restart,
resume polling the persisted Spider root. Replanning from SQL would create a second tree
writing into the same collections. The rollout blocker is recovery of an
active job tree. In the prototype test, a coordinator restart succeeded while Spider
remained live. Restarting storage with a running timeline child prevented storage from
starting, even though the API could still read the published table. [Storage restart experiment](query-early-termination-prototype-report.md#storage-restart-with-an-active-child)
