//! Archive selection and task graph construction for search queries.

use std::cmp::Reverse;
use std::num::NonZeroUsize;
use std::sync::Arc;

use clp_rust_utils::job_config::QueryJobConfig;
use clp_rust_utils::job_config::QueryJobId;
use clp_rust_utils::job_config::QueryOutput;
use clp_rust_utils::task_io::top_n::SearchArchive;
use clp_rust_utils::task_io::top_n::TopNSearch;

use super::archive_selector::ArchiveSelector;
use super::task_graph::build_query_task_graph;
use crate::Error;
use crate::job_handle::JobHandleContext;
use crate::job_handle::JobPlan;

/// Selects the archives to search and builds the query task graph.
///
/// # Returns
///
/// A [`JobPlan`] on success, or [`None`] if no archives matched and no timeline was requested.
///
/// # Errors
///
/// Returns an error if:
///
/// * Forwards [`ArchiveSelector::select`]'s return values on failure.
/// * [`Error::InvalidConfiguration`] if the configured top-N batch policy is invalid.
/// * [`Error::InvalidJobConfig`] if the selected top-N plan cannot be serialized.
/// * Forwards [`TopNSearch::root_graph`] or [`build_query_task_graph`]'s errors on failure.
pub async fn plan(
    context: Arc<JobHandleContext>,
    job_id: QueryJobId,
    query_job_config: QueryJobConfig,
    job_creation_timestamp_millisecs: i64,
) -> Result<Option<JobPlan>, Error> {
    let archives_to_search = ArchiveSelector::new(
        &context.db_pool,
        &context.db_config,
        &context.archive_selection_options,
    )
    .select(
        &query_job_config.query,
        job_creation_timestamp_millisecs,
        context.spider_option.query_task_max_retry,
    )
    .await?;

    // A timeline still needs a commit task to publish an empty result.
    if archives_to_search.is_empty() && !query_job_config.output.has_timeline() {
        return Ok(None);
    }

    let archive_count = archives_to_search.len();
    let batch_size = std::env::var("CLP_TOP_N_BATCH_SIZE")
        .ok()
        .and_then(|value| value.parse::<NonZeroUsize>().ok());
    if let QueryOutput::ResultsCache(output) = &query_job_config.output
        && let (Some(limit), Some(batch_size)) = (output.max_num_results, batch_size)
        && archive_count > 0
        && (archive_count > batch_size.get() || output.aggregation.is_some())
        && archive_count <= 4096
    {
        let mut archives: Vec<_> = archives_to_search
            .iter()
            .map(|(archive, policy)| SearchArchive {
                dataset: archive.dataset.clone(),
                uuid: archive.uuid,
                upper_bound: archive.end_timestamp.max(0),
                policy: policy.clone(),
            })
            .collect();
        archives.sort_by_key(|archive| Reverse(archive.upper_bound));
        let (previous_hit_count, constant_width) =
            match std::env::var("CLP_TOP_N_BATCH_POLICY").as_deref() {
                Ok("constant") => (None, true),
                Ok("fixed") => (None, false),
                Ok("adaptive") | Err(std::env::VarError::NotPresent) => (Some(0), false),
                _ => {
                    return Err(Error::InvalidConfiguration(
                        "CLP_TOP_N_BATCH_POLICY must be adaptive, fixed or constant".to_owned(),
                    ));
                }
            };
        let search = TopNSearch {
            job_id,
            query: query_job_config.query.clone(),
            archives,
            limit,
            aggregation: output.aggregation,
            batch_size,
            previous_hit_count,
            constant_width,
            // Spider permits depth 8. A combined query runs its first hit batch at depth 1.
            batches_left: if output.aggregation.is_some() { 8 } else { 9 },
        };
        // Leave headroom for Spider's graph, input framing and child-job limits.
        if rmp_serde::to_vec_named(&search)
            .map_err(|e| Error::InvalidJobConfig(e.to_string()))?
            .len()
            <= 1024 * 1024
        {
            let (graph, input) = search.root_graph()?;
            return Ok(Some(JobPlan {
                graph,
                input,
                num_tasks: archive_count,
            }));
        }
    }

    let (graph, input) = build_query_task_graph(
        job_id,
        &query_job_config.query,
        &query_job_config.output,
        &archives_to_search,
    )?;
    Ok(Some(JobPlan {
        num_tasks: graph.get_num_tasks(),
        graph,
        input,
    }))
}
