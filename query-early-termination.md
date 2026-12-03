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

The coordinator uses `U = max(archive.end_timestamp, 0)` **after** applying dataset,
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

## Inside a hit batch

The planner serializes the query, CLP query ID, limit, optional aggregation and ordered archive
selection into `TopNSearch`. Each archive entry carries its dataset, UUID, upper bound and
execution policy. Each batch dispatches a prefix of that selection. A task continuation carries
the unopened suffix, batch width, remaining depth budget and, for adaptive batching, the count
of hits at the preceding boundary.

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
and W the number of archives just searched. [Hit statistics and cutoff](components/clp-tdl-package/src/task/query/top_n.rs) · [Shared result filter](components/clp-rust-libs/clp-rust-utils/src/job_config/mod.rs)

| What the completed batch establishes | Next submission |
| --- | --- |
| Under N, with new hits (C > P) | Request `ceil((N − C) × W / (C − P))` archives. This covers the deficit at the observed rate of new distinct hits per archive. |
| Under N, with no increase | Request 4 × W. A zero yield gives no rate to extrapolate. |
| At N | Drop the suffix with U < T. Stop if nothing remains. Otherwise request 2 × W from the eligible prefix. |

CLP caps every request at the number of eligible archives. The forecast only sets the width.
For example, five hits in two archives with N = 50 justify a request for 18 more archives at
that rate. They do not justify skipping a single archive. Spider permits a maximum depth of
eight, with the root at zero. Each new batch adds one level, allowing eight batches in a
combined query and nine in a hit-only query. The final permitted batch takes the entire
remaining eligible selection. [Width and depth rules](components/clp-rust-libs/clp-rust-utils/src/task_io/top_n.rs) · [Measured batch decisions](query-early-termination-prototype-report.md#batch-decisions)

## Publication, reads and cancellation

MariaDB records the outcome of the query. MongoDB records when each output can be consumed.
A hit document alone proves only that a worker wrote a candidate. A readiness marker also
works for the important case in which the final table is empty.

| Output | Writer and publication point | Reader |
| --- | --- | --- |
| Hit table | Archive searches insert candidates keyed by archive and event identity in `{query_id}`. The hit commit upserts `__clp_hits_ready`. | An opt-in combined reader can proceed on the marker or on SQL success. |
| Histogram | Each count task writes per-archive bucket contributions in `{query_id}-timeline`. The root sums them, upserts numeric timestamp buckets in groups of up to 1,000 and writes `__clp_timeline_committed`. | The timeline endpoint requires the marker and SQL success. |

A retried search inserts the same event IDs. The core accepts duplicate-key errors from
that retry and propagates other write errors. A retried timeline commit reads only
per-archive contributions and replaces the same final buckets. The hit commit locks the
query row with `SELECT … FOR UPDATE` and publishes only while it is running. If cancellation
wins the lock, the new table stays private. If publication wins, a client can reread the
table even after a subsequent timeline failure or cancellation. This order avoids a
cross-database transaction. [Hit publisher](components/clp-tdl-package/src/task/query/top_n.rs) · [Timeline commit](components/clp-tdl-package/src/task/query/commit.rs)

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
The API checks publication on the MongoDB primary with local read concern. Without the
opt-in, the table waits for SQL success. With the opt-in, a terminal failure before
publication ends the wait with an error. The native WebUI tracks each stream’s EOF
separately. Hit EOF enables table export, and the user can still cancel while the timeline
is running. [Results API](components/api-server/src/client/query/results.rs) · [Readiness check](components/api-server/src/client/query/job.rs) · [Native search state](components/webui/packages/client/src/pages/SearchPage/SearchState/index.tsx)

## Enabling the planner and remaining limits

Set `CLP_TOP_N_BATCH_SIZE` to a positive integer in the coordinator to enable tree planning.
An unset, zero or invalid width selects flat dispatch. `CLP_TOP_N_BATCH_POLICY` defaults to
`adaptive` and also accepts `fixed` for fixed doubling. An invalid policy on a tree candidate
fails planning. A one-batch combined query still benefits from independent hit publication.
A hit-only query that fits in one batch uses the flat path. Empty selections complete
directly for hits or run the empty timeline commit when a histogram is requested.

The planner falls back to flat dispatch above 4,096 selected archives or 1 MiB of serialized
search state. SQL `num_tasks` records the selected archive count for a tree. Actual hit work
is visible in the Spider batch graphs. The serialization check measures the state, while
Spider also limits encoded children and aggregate submissions. Large selections and
concurrent queries need further measurement. [Planner and guards](components/query-coordinator/src/job_handle/query/plan.rs) · [Spider submission limits](https://github.com/y-scope/spider/blob/e8bbfbe5/components/spider-core/src/job/submission.rs)

Use matching revisions of Spider storage, scheduler and workers so that storage enforces
the task dependencies in the submitted graph. The rollout blocker is recovery of an
active job tree. In the prototype test, a coordinator restart succeeded while Spider
remained live. Restarting storage with a running timeline child prevented storage from
starting, even though the API could still read the published table. [Storage restart experiment](query-early-termination-prototype-report.md#storage-restart-with-an-active-child)
