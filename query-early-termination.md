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
conditions under one query ID. The hit search opens archives in batches and stops when older
archives cannot change the answer. The timeline visits every archive. The API can publish a final
hit table while the timeline is still running. [Archive selection](components/query-coordinator/src/job_handle/query/archive_selector.rs) ·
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

After a successful batch, a worker reads the Nth stored search document in descending timestamp
and ascending document ID order. It uses the same filter as the API, an index on
`{timestamp: -1, _id: 1}`, and a primary read with local read concern. It requests one timestamp
after skipping N − 1 hits. Persisted document identities suppress duplicates from task retries.
If no Nth hit exists, the search continues. Otherwise it stops only when that hit’s timestamp is
**strictly greater** than the largest remaining bound. An archive ending at exactly 10:15 in
the example must still be searched because another 10:15 hit could win the ID tie-break. A
failed database read follows the task retry policy. The reference is what a sorted, exhaustive
CLP query returns on the same archives. If several records tie for the last local slot within one
archive, the existing core search still decides which records that archive emits. An unsorted API read returns up to N rows in worker write
order, which depends on scheduling.
[Worker cutoff](components/clp-tdl-package/src/task/query/top_n.rs) ·
[Result retrieval](components/api-server/src/client/query/results.rs)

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
Once MongoDB acknowledges the marker,
the table remains published even if the worker subsequently loses its SQL connection or the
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

The prototype is opt-in at the query coordinator. A positive `CLP_TOP_N_BATCH_SIZE` selects the
first batch width. An unset value or zero uses the flat graph, providing a baseline in the same
binary. Later batches double in width. Spider’s maximum depth of eight allows five hit batches
when the first batch is the root, or four when it is a child of a combined query. The last
available batch takes the entire remaining selection. This bounds the number of cutoff reads and
avoids submitting children beyond Spider’s depth limit. A small first batch can save scans on
dense searches and leave workers idle on sparse ones. On HDFS, two archives settled the match-all
query, while the error query needed all 32. [Prototype report](query-early-termination-prototype-report.md)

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
