# Top-N search and early publication

## High-level design

A user asks for the three most recent errors in the last 24 hours and a timeline of errors per
hour. Suppose this morning’s archives contain errors at 10:58, 10:42, and 10:15. An unopened
archive whose newest possible event is at 10:30 could change the table. Once the newest possible
event in every unopened archive is older than 10:15, the table is final. Yesterday’s archives
still contribute to the hourly counts. The user should be able to read the three rows while
workers finish counting yesterday’s errors.

Today the flat CLP search graph gives every selected archive a task. For a combined query the
task runs a limited hit search and an exhaustive count-by-time search, and the results API waits
for the entire job to succeed. This design gives those two outputs separate completion
conditions under one query ID. The hit search starts with a small batch of recent archives. If
that batch finds few errors, the next one can be wider. Once the table is full, the search
skips archives whose time bounds prove they cannot change the answer. The timeline visits
every selected archive. The API can publish a final table while the timeline is still running. [Archive selection](components/query-coordinator/src/job_handle/query/archive_selector.rs) ·
[Current worker commands](components/clp-tdl-package/src/task/query/search.rs)

```mermaid
flowchart TD
    Query["Combined query"] --> Search["Search newest batch for hits"]
    Query --> Count["Count matches in all selected archives"]
    Search --> Check{"Top-N proven or archives exhausted?"}
    Check -->|No| Older["Search next batch"]
    Older --> Check
    Check -->|Yes| Rows["Publish final table"]
    Rows --> Finish["Commit timeline and finish query"]
    Count --> Finish
```

A published table may have fewer than N rows, including zero. Returning a provisional list as
workers find matches would require clients to handle replacements when newer hits arrive. The
prototype publishes once, so clients can render the same rows after reconnecting.

## Detailed design

### Which archives can change the answer?

When it picks up the submitted query, the coordinator selects archives across the datasets
using the existing time-range and retention filters. It freezes the archive IDs, dataset names, and
execution policies so that a retry searches the same inputs. Each selected archive has an integer end timestamp.
Because a record without a timestamp can be emitted at zero, the coordinator uses
`max(end_timestamp, 0)` as the upper bound. It orders the selection by that bound across datasets.
The proof assumes an immutable archive and trustworthy metadata. A future metadata format
supporting unknown bounds would need to search those archives before applying the cutoff.
[Timestamp metadata](components/core/src/clp_s/TimestampDictionaryWriter.cpp) ·
[Timestamp fallback](components/core/src/clp_s/SchemaReader.hpp)

After each successful batch with more archives to consider, a worker reads the newest N stored
hits in descending timestamp and ascending document ID order. MongoDB returns a summary of
those rows. Once the table is full, the timestamp of its last row is a lower bound on the
timestamp needed to enter the final table. Additional hits can only raise that threshold or
leave it unchanged. The worker can therefore drop the entire suffix of archives whose upper
bounds are **strictly older**. In the opening example, another 10:15 error could win the ID
tie-break, so every archive ending at 10:15 stays eligible. If the suffix covers every remaining
archive, the search is finished.

The cutoff and API use the same event-document filter and sort order. The worker uses a
`{timestamp: -1, _id: 1}` index and a primary read with local read concern after the batch’s
writes have succeeded. A failed read follows the task retry policy. The reference answer is a
sorted, exhaustive CLP query over the same inputs, including the existing core’s selection of
local winners when a timestamp tie falls on an archive’s Nth row. An unsorted API read still
uses worker write order. [Worker cutoff](components/clp-tdl-package/src/task/query/top_n.rs) ·
[Result retrieval](components/api-server/src/client/query/results.rs)

### Choosing how many archives to search next

Suppose a user wants 50 rows and the first two archives produce five. At 2.5 hits per archive,
the remaining 45 hits would take another 18 archives. The worker can schedule those 18 in
parallel. If the estimate is too low, the next completed batch provides a new observation. If
it is too high, every archive already in the batch still runs. That is what happened on HDFS. The next 18 archives yielded just seven more hits, so
CLP opened the last 12 together. It saved one scheduling round over doubling. Only the
timestamp proof or exhaustion of the selection can finish the hit search.
[Measured batch widths](query-early-termination-prototype-report.md#why-the-batch-widths-changed)

While fewer than N hits exist, the worker estimates the next width as
`ceil((N − stored hits) × last batch width / new hits in that batch)`, capped at the number
of remaining archives. It uses the number of distinct hits stored under the query ID. Subtracting
the previous boundary’s count gives the last batch’s contribution. Stable document IDs keep
a retried archive from inflating that number.
The count and last timestamp come from the same bounded read. This adds no archive scan, and a
hit-only query needs no count-by-time tasks.

A zero-hit batch gives no rate to divide by. The prototype searches up to four times the
previous width. Two empty archives thus lead to a batch of up to eight. Errors sometimes
cluster in just one archive, so an empty batch is weak evidence for dispatching the rest of a
large selection. For the benchmark that found all its matches in the fifth archive,
that choice opened ten archives in total, compared with six under fixed doubling. When the
query stayed empty, fourfold growth saved a round. This multiplier is a prototype choice.

As soon as N rows exist, the worker drops the provably older suffix described above. It searches
up to twice the last batch width among the archives still eligible, then checks the threshold
again. Spider’s final available batch consumes all remaining eligible archives. The timeline
child always receives the original selection. [Batch graph and continuation](components/clp-rust-libs/clp-rust-utils/src/task_io/top_n.rs)

### How Spider enforces a batch boundary

A batch is a Spider job with one regular task per archive. A helper in that job prepares a child
containing the cutoff check. Spider registers the child after *all* regular tasks succeed. The
helper can therefore finish first without letting the check race outstanding hit writes. If more
work is necessary, the check prepares another batch as its child. If the cutoff holds, it returns
success with no children. This skips work before it is scheduled. Treating the cutoff as a
root cancellation would interrupt the timeline and report a cancelled query to the client.
An explicit user cancellation still targets the root job, and a failed required task still fails
the query. CLP records the number of selected archives explicitly for
a tree plan because the root task count cannot describe work in its descendants.
[Graph builder](components/clp-rust-libs/clp-rust-utils/src/task_io/top_n.rs) ·
[Spider child registration](https://github.com/y-scope/spider/blob/56de3d7c/components/spider-storage/src/state/tree_committer/planned_round.rs)

A hit-only search can put its first batch in the root. For a combined query a regular task in
the root submits two children. One runs the same hit search and the other dispatches a count-only
task for each archive. Each count task scans its archive and counts every match, reporting one total
for each occupied time bucket. An archive with no competitive top-N hit can still add
thousands of events to a bucket. A hit-only request skips this entire branch. The root commit merges
the contributions and publishes the completed histogram after both children succeed. Separating
the commands reuses the existing core implementation. It costs two reads of archives that supply
both outputs, while older archives can incur only the count pass. Collecting both outputs in one
core pass is a possible later optimization. [Timeline publication](components/clp-tdl-package/src/task/query/commit.rs)

### How readers learn that the table is final

The hit subtree has its own commit task. Its graph output carries the CLP query ID, allowing the
task to find the same hit collection the workers wrote. The task locks the SQL query row, checks
that the query is running, and upserts a MongoDB document with the reserved string ID
`__clp_hits_ready`. The API’s search filter admits event documents with structured IDs, so this
marker never appears as a result row. The same marker represents a final empty table.

The initial proposal called for storing a `hits_ready_at` timestamp in SQL. The prototype stores the marker
next to the hits so readers can check publication in MongoDB and existing installations can
keep their SQL schema. The SQL lock orders publication with a concurrent cancellation request.
Once MongoDB acknowledges the marker, the table remains published even if the worker subsequently loses its SQL connection or the
timeline fails. Retrying the upsert is safe. Failure or cancellation before publication ends a
waiting request with the job outcome.

A client opts in with `GET /query_results/{id}?early_hits=true&sorted=true`. For a combined finite
query the endpoint waits for the marker or overall success. The latter also serves flat plans and
older jobs. A published table can be read while the root runs and remains readable for its normal
retention period. The native WebUI tracks the two streams independently. It renders
the completed rows, shows “Computing timeline…” and keeps cancellation available. If the
timeline fails, the rows stay visible alongside that outcome. The timeline endpoint still
requires overall success and its own commit marker. Existing API clients retain their usual
wait-for-success behavior by default. [Results API](components/api-server/src/client/query/results.rs) ·
[Timeline API](components/api-server/src/client/query/timeline.rs)

## Implementation choices and rollout

The coordinator uses the flat exhaustive graph when `CLP_TOP_N_BATCH_SIZE` is unset or zero.
A positive value enables batching and sets its first width. New eligible queries default to the
adaptive policy. Setting `CLP_TOP_N_BATCH_POLICY=fixed` selects the original doubling policy
for comparison. Both policies use the same archive workers, publication protocol, and strict
timestamp tie rule. The fixed policy checks whether it can stop before each next batch. The
adaptive policy can also discard older archives when some of the remaining selection is still
eligible. [Three-policy benchmark](query-early-termination-prototype-report.md)

Spider’s maximum depth of eight allows five hit batches when the first batch is the root, or
four when it is a child of a combined query. Each continuation carries the remaining archive
selection and enough state to make the next decision after the current batch succeeds. Older
in-flight continuations use the fixed policy that created them. Exhausting the depth budget
always leaves enough room to search the remaining eligible archives in a single batch.

Empty selections use the existing completion path, which also publishes an empty timeline where
needed. A hit-only query that fits in one batch uses the flat graph. Unlimited, file, network,
and extraction requests use the existing plans. Oversized finite plans also fall back to the flat
graph. The prototype caps the tree at 4,096 archives and 1 MiB of serialized search metadata.
These conservative cutoffs simplify the prototype. A deployable planner should also account for
the encoded child graphs and the configured database statement limit.
[Planner](components/query-coordinator/src/job_handle/query/plan.rs) ·
[Spider limits](https://github.com/y-scope/spider/blob/56de3d7c/components/spider-storage/src/limits.rs)

The implementation starts from CLP `90b89523` and upgrades its Spider dependencies and runtime
pins to `56de3d7c`. **Production rollout depends on Spider storage restart recovery.** The CLP
coordinator can reattach to a live Spider root after its own restart. At this Spider revision,
storage startup reconstructs recoverable jobs as separate roots and its query omits parents in
`BlockingOnChildren`. In a restart experiment with a blocked root, the restarted service failed to
find that root and shut down. The report records the observed client and service outcomes. An upgrade test
on an existing database and a successful restart with a blocked root are prerequisites for
enabling trees by default. [Spider storage recovery](https://github.com/y-scope/spider/blob/56de3d7c/components/spider-storage/src/state/runtime.rs) ·
[Spider recovery SQL](https://github.com/y-scope/spider/blob/56de3d7c/components/spider-storage/src/db/mariadb/job.rs)
