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
            self.append_control(&mut graph, &mut inputs, "query::start_search", false)?;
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
        let batch_len = if self.batches_left <= 1 {
            self.archives.len()
        } else {
            self.batch_size.get().min(self.archives.len())
        };
        let commit = publish_hits.then(|| termination_task("query::publish_hits"));
        let mut graph = TaskGraph::new(commit, None)?;
        let mut inputs = TaskGraphInputBuilder::new();
        self.append_archive_tasks(&mut graph, &mut inputs, &self.archives[..batch_len], false)?;
        if batch_len < self.archives.len() || publish_hits {
            let mut remaining = self.clone();
            remaining.archives.drain(..batch_len);
            remaining.batch_size = remaining
                .batch_size
                .saturating_add(remaining.batch_size.get());
            remaining.batches_left = remaining.batches_left.saturating_sub(1);
            remaining.append_control(&mut graph, &mut inputs, "query::after_batch", true)?;
        }
        Ok((graph, inputs.build()))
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

    /// Builds the regular task that decides whether to submit the next batch.
    ///
    /// # Errors
    ///
    /// Returns an error if the graph is invalid or its inputs cannot be serialized.
    pub fn cutoff_graph(&self) -> Result<Graph, Error> {
        let mut graph = TaskGraph::new(None, None)?;
        let mut inputs = TaskGraphInputBuilder::new();
        self.append_control(&mut graph, &mut inputs, "query::check_cutoff", false)?;
        Ok((graph, inputs.build()))
    }

    fn append_control(
        &self,
        graph: &mut TaskGraph,
        inputs: &mut TaskGraphInputBuilder,
        function: &str,
        returns_job_id: bool,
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

    #[test]
    fn batches_search_the_entire_suffix_at_the_depth_limit() -> anyhow::Result<()> {
        let dataset = DatasetName::default();
        let search = TopNSearch {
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
        };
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
