//! Spider graphs for finite results-cache searches.

use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::num::NonZeroU32;
use std::num::NonZeroUsize;

use serde::Deserialize;
use serde::Serialize;
use spider_core::task::DataTypeDescriptor;
use spider_core::task::ExecutionPolicy;
use spider_core::task::TaskDescriptor;
use spider_core::task::TaskGraph;
use spider_core::task::TaskIndex;
use spider_core::task::TdlContext;
use spider_core::task::TerminationTaskDescriptor;
use spider_core::task::ValueTypeDescriptor;
use spider_core::types::io::TaskGraphInput;
use spider_core::types::io::TaskGraphInputBuilder;

use crate::dataset::DatasetName;
use crate::job_config::Aggregation;
use crate::job_config::QueryJobId;
use crate::job_config::QueryOutput;
use crate::job_config::ResultsCacheOutput;
use crate::job_config::SearchQuery;
use crate::types::ArchiveUuid;

/// A Spider graph paired with its positional input.
type Graph = (TaskGraph, TaskGraphInput);

/// Errors constructing a Spider search graph.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Graph(#[from] spider_core::task::Error),

    #[error(transparent)]
    Input(#[from] spider_core::types::io::TaskGraphInputError),
}

/// A selected archive with a conservative upper bound on every emitted hit timestamp.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct SearchArchive {
    pub dataset: DatasetName,
    pub uuid: ArchiveUuid,
    pub upper_bound: i64,
    pub policy: ExecutionPolicy,
}

/// Progress of the persisted top-N table at a completed batch boundary.
#[derive(Clone, Copy, Debug)]
pub enum HitProgress {
    BelowLimit { count: u32 },
    AtLimit { nth_timestamp: i64 },
}

/// Frozen inputs for a top-N search, ordered by descending archive upper bound.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct TopNSearch {
    pub job_id: QueryJobId,
    pub query: SearchQuery,
    pub archives: Vec<SearchArchive>,
    pub limit: NonZeroU32,
    pub aggregation: Option<Aggregation>,
    pub batch_size: NonZeroUsize,
    pub batches_left: usize,

    /// Committed hit count before this batch, capped at the query limit.
    /// Older plans omit this field and retain their original doubling schedule.
    #[serde(default)]
    pub previous_hit_count: Option<u32>,

    #[serde(default)]
    pub constant_width: bool,
}

impl TopNSearch {
    /// Builds the first batch or the root that starts sibling hit and timeline jobs.
    ///
    /// # Errors
    ///
    /// Returns an error if the graph is invalid or its inputs cannot be serialized.
    pub fn root_graph(&self) -> Result<Graph, Error> {
        if self.aggregation.is_some() {
            let mut graph = TaskGraph::new(Some(termination_task("query::commit_timeline")), None)?;
            let mut inputs = TaskGraphInputBuilder::new();
            self.append_control(
                &mut graph,
                &mut inputs,
                "query::start_search",
                false,
                vec![],
            )?;
            Ok((graph, inputs.build()))
        } else {
            self.hit_graph(false)
        }
    }

    /// Builds one batch with a continuation carrying the remaining selection.
    ///
    /// # Errors
    ///
    /// Returns an error if the graph is invalid or its inputs cannot be serialized.
    pub fn hit_graph(&self, publish_hits: bool) -> Result<Graph, Error> {
        let batch_len = self.batch_len();
        let commit = publish_hits.then(|| termination_task("query::publish_hits"));
        let mut graph = TaskGraph::new(commit, None)?;
        let mut inputs = TaskGraphInputBuilder::new();
        self.append_archive_tasks(&mut graph, &mut inputs, &self.archives[..batch_len], false)?;
        if batch_len < self.archives.len() || publish_hits {
            let mut remaining = self.clone();
            remaining.archives.drain(..batch_len);
            if remaining.previous_hit_count.is_none() && !remaining.constant_width {
                remaining.batch_size = remaining
                    .batch_size
                    .saturating_add(remaining.batch_size.get());
            } else if let Some(actual_width) = NonZeroUsize::new(batch_len) {
                remaining.batch_size = actual_width;
            }
            remaining.batches_left = remaining.batches_left.saturating_sub(1);
            let archive_tasks = (0..graph.get_num_tasks()).collect();
            remaining.append_control(
                &mut graph,
                &mut inputs,
                "query::finish_hit_batch",
                true,
                archive_tasks,
            )?;
        }
        Ok((graph, inputs.build()))
    }

    /// Returns the number of archives to dispatch at the current tree depth.
    #[must_use]
    pub fn batch_len(&self) -> usize {
        if self.batches_left <= 1 {
            self.archives.len()
        } else {
            self.batch_size.get().min(self.archives.len())
        }
    }

    /// Updates the adaptive batch width and returns the timestamp used to trim the selection.
    pub fn adapt_batch(&mut self, progress: HitProgress) -> Option<i64> {
        let previous_count = self.previous_hit_count?;
        let previous_width = self.batch_size.get();
        let (count, next_width, cutoff) = match progress {
            HitProgress::AtLimit { nth_timestamp } => {
                let eligible = self
                    .archives
                    .partition_point(|archive| archive.upper_bound >= nth_timestamp);
                self.archives.truncate(eligible);
                (
                    self.limit.get(),
                    previous_width.saturating_mul(2),
                    Some(nth_timestamp),
                )
            }
            HitProgress::BelowLimit { count } if count > previous_count => {
                let deficit = self.limit.get().saturating_sub(count);
                let delta = count - previous_count;
                let estimate =
                    (u128::from(deficit) * previous_width as u128).div_ceil(u128::from(delta));
                (count, usize::try_from(estimate).unwrap_or(usize::MAX), None)
            }
            HitProgress::BelowLimit { count } => (count, previous_width.saturating_mul(4), None),
        };
        if let Some(width) = NonZeroUsize::new(next_width.min(self.archives.len())) {
            self.batch_size = width;
        }
        self.previous_hit_count = Some(count);
        cutoff
    }

    /// Builds a count-only task for each selected archive.
    ///
    /// # Errors
    ///
    /// Returns an error if the graph is invalid or its inputs cannot be serialized.
    pub fn timeline_graph(&self) -> Result<Graph, Error> {
        let mut graph = TaskGraph::new(None, None)?;
        let mut inputs = TaskGraphInputBuilder::new();
        self.append_archive_tasks(&mut graph, &mut inputs, &self.archives, true)?;
        Ok((graph, inputs.build()))
    }

    /// Builds the cutoff child for an in-flight `query::after_batch` task.
    ///
    /// # Errors
    ///
    /// Returns an error if the graph is invalid or its inputs cannot be serialized.
    pub fn cutoff_graph(&self) -> Result<Graph, Error> {
        let mut graph = TaskGraph::new(None, None)?;
        let mut inputs = TaskGraphInputBuilder::new();
        self.append_control(
            &mut graph,
            &mut inputs,
            "query::check_cutoff",
            false,
            vec![],
        )?;
        Ok((graph, inputs.build()))
    }

    fn append_control(
        &self,
        graph: &mut TaskGraph,
        inputs: &mut TaskGraphInputBuilder,
        function: &str,
        returns_job_id: bool,
        wait_for: Vec<TaskIndex>,
    ) -> Result<(), Error> {
        graph.insert_task(TaskDescriptor {
            tdl_context: context(function),
            execution_policy: Some(control_policy()),
            inputs: vec![DataTypeDescriptor::Value(
                ValueTypeDescriptor::struct_from_name("TopNSearch")?,
            )],
            outputs: if returns_job_id {
                vec![DataTypeDescriptor::Value(ValueTypeDescriptor::int32())]
            } else {
                vec![]
            },
            input_sources: None,
            wait_for,
        })?;
        inputs.append_task_input(self)?;
        Ok(())
    }

    fn append_archive_tasks(
        &self,
        graph: &mut TaskGraph,
        inputs: &mut TaskGraphInputBuilder,
        archives: &[SearchArchive],
        timeline_only: bool,
    ) -> Result<(), Error> {
        let output = QueryOutput::ResultsCache(ResultsCacheOutput {
            max_num_results: Some(self.limit),
            aggregation: if timeline_only {
                self.aggregation
            } else {
                None
            },
        });
        append_archive_tasks(
            graph,
            inputs,
            self.job_id,
            &self.query,
            &output,
            timeline_only,
            archives
                .iter()
                .map(|archive| (&archive.dataset, archive.uuid, &archive.policy)),
        )
    }
}

/// Appends one search task per archive, sharing the query, output and dataset inputs.
///
/// # Type Parameters
///
/// * `'archive` - Lifetime of archive metadata yielded by the input iterator.
///
/// # Errors
///
/// Returns an error if an archive task or its positional inputs cannot be added.
pub fn append_archive_tasks<'archive>(
    graph: &mut TaskGraph,
    inputs: &mut TaskGraphInputBuilder,
    job_id: QueryJobId,
    query: &SearchQuery,
    output: &QueryOutput,
    timeline_only: bool,
    archives: impl Iterator<
        Item = (
            &'archive DatasetName,
            ArchiveUuid,
            &'archive ExecutionPolicy,
        ),
    >,
) -> Result<(), Error> {
    let job = inputs.create_shared_input_payload(&job_id)?;
    let query = inputs.create_shared_input_payload(query)?;
    let output = inputs.create_shared_input_payload(output)?;
    let mut datasets = HashMap::new();
    for (dataset, uuid, policy) in archives {
        graph.insert_task(TaskDescriptor {
            tdl_context: context(if timeline_only {
                "query::count_timeline"
            } else {
                "query::clp_s_search"
            }),
            execution_policy: Some(policy.clone()),
            inputs: vec![
                DataTypeDescriptor::Value(ValueTypeDescriptor::int32()),
                DataTypeDescriptor::Value(ValueTypeDescriptor::struct_from_name("SearchQuery")?),
                DataTypeDescriptor::Value(ValueTypeDescriptor::struct_from_name("DatasetName")?),
                DataTypeDescriptor::Value(ValueTypeDescriptor::struct_from_name("NonEmptyString")?),
                DataTypeDescriptor::Value(ValueTypeDescriptor::struct_from_name("QueryOutput")?),
            ],
            outputs: vec![],
            input_sources: None,
            wait_for: vec![],
        })?;
        inputs.append_shared_task_input(job)?;
        inputs.append_shared_task_input(query)?;
        let dataset_input = match datasets.entry(dataset) {
            Entry::Occupied(entry) => *entry.get(),
            Entry::Vacant(entry) => {
                let input = inputs.create_shared_input_payload(entry.key())?;
                *entry.insert(input)
            }
        };
        inputs.append_shared_task_input(dataset_input)?;
        inputs.append_task_input(&uuid)?;
        inputs.append_shared_task_input(output)?;
    }
    Ok(())
}

fn control_policy() -> ExecutionPolicy {
    ExecutionPolicy {
        max_num_retry: 3,
        ..ExecutionPolicy::default()
    }
}

fn context(function: &str) -> TdlContext {
    TdlContext {
        package: "clp".to_owned(),
        task_func: function.to_owned(),
    }
}

fn termination_task(function: &str) -> TerminationTaskDescriptor {
    TerminationTaskDescriptor {
        tdl_context: context(function),
        execution_policy: Some(control_policy()),
    }
}

#[cfg(test)]
mod tests {
    use std::convert::identity;
    use std::num::NonZeroU32;
    use std::num::NonZeroUsize;

    use non_empty_string::NonEmptyString;
    use spider_core::task::ExecutionPolicy;
    use spider_core::task::TaskGraph;

    use super::HitProgress;
    use super::SearchArchive;
    use super::TopNSearch;
    use crate::dataset::DatasetName;
    use crate::dataset::NonEmptyDatasetNames;
    use crate::job_config::Aggregation;
    use crate::job_config::QueryOutput;
    use crate::job_config::ResultsCacheOutput;
    use crate::job_config::SearchQuery;
    use crate::job_config::TimeRange;
    use crate::types::PositiveI64;
    use crate::types::non_empty_string::ExpectedNonEmpty;

    fn search_fixture() -> anyhow::Result<TopNSearch> {
        let dataset = DatasetName::default();
        Ok(TopNSearch {
            job_id: 42,
            query: SearchQuery {
                datasets: NonEmptyDatasetNames::try_from(vec![dataset.clone()])?,
                query_string: NonEmptyString::from_static_str("*"),
                time_range: TimeRange::default(),
                ignore_case: false,
            },
            archives: (1..=8)
                .rev()
                .map(|bound| -> anyhow::Result<_> {
                    Ok(SearchArchive {
                        dataset: dataset.clone(),
                        uuid: format!("00000000-0000-0000-0000-{bound:012}").parse()?,
                        upper_bound: bound,
                        policy: ExecutionPolicy::default(),
                    })
                })
                .collect::<anyhow::Result<_>>()?,
            limit: NonZeroU32::MIN,
            aggregation: Some(Aggregation::CountByTime {
                bucket_size_millisecs: PositiveI64::new(60_000).expect("60,000 is positive"),
            }),
            batch_size: NonZeroUsize::MIN,
            batches_left: 2,
            previous_hit_count: None,
            constant_width: false,
        })
    }

    #[test]
    fn older_plans_retain_the_fixed_schedule() -> anyhow::Result<()> {
        let search = search_fixture()?;
        let bytes = rmp_serde::to_vec(&(
            search.job_id,
            search.query,
            search.archives,
            search.limit,
            search.aggregation,
            search.batch_size,
            search.batches_left,
        ))?;
        let resumed: TopNSearch = rmp_serde::from_slice(&bytes)?;
        assert_eq!(resumed.previous_hit_count, None);
        let (_, inputs) = resumed.hit_graph(false)?;
        let tail: TopNSearch = rmp_serde::from_slice(&inputs.into_positional_inputs(identity)[5])?;
        assert_eq!(tail.batch_size.get(), 2);
        Ok(())
    }

    #[test]
    fn cutoff_waits_for_all_archives_and_keeps_its_external_search_input() -> anyhow::Result<()> {
        let mut search = search_fixture()?;
        search.batch_size = NonZeroUsize::new(3).expect("3 is positive");
        let (graph, input) = search.hit_graph(true)?;
        let graph = TaskGraph::from_msgpack(&graph.to_msgpack()?)?;

        let cutoff = graph
            .get_task(3)
            .expect("the cutoff follows three archives");
        assert_eq!(
            cutoff.get_tdl_context().task_func,
            "query::finish_hit_batch"
        );
        assert_eq!(cutoff.get_parent_indices(), &[0, 1, 2]);
        assert!(cutoff.is_input_task());
        assert!(cutoff.is_output_task());
        assert_eq!(cutoff.get_input_dep_indices().len(), 1);
        for index in 0..3 {
            let leaf = graph.get_task(index).expect("archive is in the batch");
            assert!(leaf.is_root_task());
            assert_eq!(leaf.get_child_indices(), &[3]);
            assert_eq!(leaf.get_output_dep_indices(), &Vec::<usize>::new());
        }
        let values = input.into_positional_inputs(identity);
        assert_eq!(graph.get_task_graph_input_indices().len(), values.len());
        let continuation: TopNSearch = rmp_serde::from_slice(&values[15])?;
        assert_eq!(continuation.job_id, search.job_id);
        assert_eq!(continuation.archives.len(), 5);
        assert_eq!(continuation.batches_left, 1);
        Ok(())
    }

    #[test]
    fn last_combined_batch_returns_the_job_id_for_publication() -> anyhow::Result<()> {
        let mut search = search_fixture()?;
        search.batches_left = 1;
        let (graph, inputs) = search.hit_graph(true)?;
        let cutoff = graph
            .get_task(8)
            .expect("the final cutoff follows eight archives");
        assert_eq!(cutoff.get_parent_indices(), &(0..8).collect::<Vec<_>>());
        assert_eq!(cutoff.get_output_dep_indices().len(), 1);
        assert_eq!(
            graph.get_task_graph_output_indices(),
            *cutoff.get_output_dep_indices()
        );
        assert_eq!(
            graph
                .get_commit_task_descriptor()
                .expect("combined hits have a commit")
                .tdl_context
                .task_func,
            "query::publish_hits"
        );
        let values = inputs.into_positional_inputs(identity);
        let remaining: TopNSearch = rmp_serde::from_slice(&values[40])?;
        assert_eq!(remaining.job_id, search.job_id);
        assert!(remaining.archives.is_empty());
        Ok(())
    }

    #[test]
    fn in_flight_helpers_preserve_their_standalone_cutoff_contract() -> anyhow::Result<()> {
        let search = search_fixture()?;
        let (graph, inputs) = search.cutoff_graph()?;
        let cutoff = graph.get_task(0).expect("a legacy cutoff is a single task");
        assert_eq!(graph.get_num_tasks(), 1);
        assert_eq!(cutoff.get_tdl_context().task_func, "query::check_cutoff");
        assert!(cutoff.is_root_task());
        assert_eq!(graph.get_task_graph_output_indices(), Vec::<usize>::new());
        let values = inputs.into_positional_inputs(identity);
        let resumed: TopNSearch = rmp_serde::from_slice(&values[0])?;
        assert_eq!(resumed.batches_left, search.batches_left);
        Ok(())
    }

    #[test]
    fn underfull_forecast_uses_last_batch_yield_and_rounds_up() -> anyhow::Result<()> {
        let mut search = search_fixture()?;
        search.limit = NonZeroU32::new(14).expect("14 is positive");
        search.batch_size = NonZeroUsize::new(2).expect("2 is positive");
        search.previous_hit_count = Some(4);
        let (_, inputs) = search.hit_graph(false)?;
        let mut tail: TopNSearch =
            rmp_serde::from_slice(&inputs.into_positional_inputs(identity)[10])?;
        assert_eq!(tail.batch_size.get(), 2);
        assert_eq!(tail.previous_hit_count, Some(4));
        assert_eq!(tail.adapt_batch(HitProgress::BelowLimit { count: 7 }), None);
        assert_eq!(tail.batch_size.get(), 5);
        assert_eq!(tail.previous_hit_count, Some(7));
        assert_eq!(tail.batch_len(), 6);
        Ok(())
    }

    #[test]
    fn zero_yield_grows_fourfold_until_the_selection_is_exhausted() -> anyhow::Result<()> {
        let mut search = search_fixture()?;
        search.previous_hit_count = Some(0);
        assert_eq!(
            search.adapt_batch(HitProgress::BelowLimit { count: 0 }),
            None
        );
        assert_eq!(search.batch_len(), 4);
        assert_eq!(
            search.adapt_batch(HitProgress::BelowLimit { count: 0 }),
            None
        );
        assert_eq!(search.batch_len(), 8);
        Ok(())
    }

    #[test]
    fn a_full_table_trims_the_strict_suffix_and_keeps_tied_archives() -> anyhow::Result<()> {
        let mut search = search_fixture()?;
        search.previous_hit_count = Some(0);
        assert_eq!(
            search.adapt_batch(HitProgress::AtLimit { nth_timestamp: 5 }),
            Some(5)
        );
        assert_eq!(search.archives.len(), 4);
        assert_eq!(search.batch_len(), 2);
        assert_eq!(
            search.archives.last().map(|archive| archive.upper_bound),
            Some(5)
        );
        search.batches_left = 1;
        assert_eq!(search.batch_len(), 4);
        assert_eq!(
            search.adapt_batch(HitProgress::AtLimit { nth_timestamp: 9 }),
            Some(9)
        );
        assert_eq!(search.batch_len(), 0);
        Ok(())
    }

    #[test]
    fn batches_search_the_entire_suffix_at_the_depth_limit() -> anyhow::Result<()> {
        let search = search_fixture()?;
        let (batch, inputs) = search.hit_graph(true)?;
        assert_eq!(batch.get_num_tasks(), 2);
        let inputs = inputs.into_positional_inputs(identity);
        let output: QueryOutput = rmp_serde::from_slice(&inputs[4])?;
        assert_eq!(
            output,
            QueryOutput::ResultsCache(ResultsCacheOutput {
                max_num_results: Some(search.limit),
                aggregation: None
            })
        );
        let tail: TopNSearch = rmp_serde::from_slice(&inputs[5])?;
        assert_eq!(
            tail.archives
                .iter()
                .map(|archive| archive.upper_bound)
                .collect::<Vec<_>>(),
            vec![7, 6, 5, 4, 3, 2, 1]
        );
        assert_eq!(tail.batch_size.get(), 2);
        let (last, _) = tail.hit_graph(false)?;
        assert_eq!(last.get_num_tasks(), 7);
        let (timeline, timeline_inputs) = search.timeline_graph()?;
        assert_eq!(timeline.get_num_tasks(), 8);
        let task = timeline
            .get_task(0)
            .expect("timeline includes the first archive");
        assert_eq!(task.get_tdl_context().task_func, "query::count_timeline");
        let values = timeline_inputs.into_positional_inputs(identity);
        let output: QueryOutput = rmp_serde::from_slice(&values[4])?;
        assert!(output.has_timeline());
        Ok(())
    }
}
