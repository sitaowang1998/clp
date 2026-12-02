//! Spider tasks for deciding which archive batch to search and publishing final hits.

use anyhow::Context;
use clp_rust_utils::database::mysql::create_clp_db_mysql_pool;
use clp_rust_utils::job_config::HITS_READY_MARKER_ID;
use clp_rust_utils::job_config::QueryJobId;
use clp_rust_utils::job_config::QueryJobStatus;
use clp_rust_utils::job_config::search_document_filter;
use clp_rust_utils::task_io::top_n::TopNSearch;
use mongodb::Client;
use mongodb::Collection;
use mongodb::IndexModel;
use mongodb::bson::Document;
use mongodb::bson::doc;
use mongodb::options::ReadConcern;
use mongodb::options::ReadPreference;
use mongodb::options::SelectionCriteria;
use spider_tdl::TaskContext;
use spider_tdl::TdlError;
use spider_tdl::task;

use super::results_cache::parse_results_cache_uri;
use crate::common::runtime;
use crate::common::spider_task_executor_config;
use crate::task::utils::db_credentials_from_env;

#[task(name = "query::start_search")]
pub(crate) fn start_search_task(ctx: TaskContext, search: TopNSearch) -> Result<(), TdlError> {
    let (hits, hit_inputs) = search.hit_graph(true).map_err(task_error)?;
    ctx.create_child_job_submission(&hits, &hit_inputs)?;
    let (timeline, timeline_inputs) = search.timeline_graph().map_err(task_error)?;
    ctx.create_child_job_submission(&timeline, &timeline_inputs)
}

#[task(name = "query::after_batch")]
pub(crate) fn after_batch_task(
    ctx: TaskContext,
    search: TopNSearch,
) -> Result<QueryJobId, TdlError> {
    if !search.archives.is_empty() {
        let (graph, inputs) = search.cutoff_graph().map_err(task_error)?;
        ctx.create_child_job_submission(&graph, &inputs)?;
    }
    Ok(search.job_id)
}

#[task(name = "query::check_cutoff")]
pub(crate) fn check_cutoff_task(ctx: TaskContext, search: TopNSearch) -> Result<(), TdlError> {
    let Some(next) = search.archives.first() else {
        return Ok(());
    };
    let threshold = runtime().block_on(cutoff(&search)).map_err(task_error)?;
    let can_stop = hits_are_final(threshold, next.upper_bound);
    tracing::info!(
        query_job_id = search.job_id,
        ?threshold,
        remaining = search.archives.len(),
        upper_bound = next.upper_bound,
        can_stop,
        "Checked top-N cutoff."
    );
    if !can_stop {
        let (graph, inputs) = search.hit_graph(false).map_err(task_error)?;
        ctx.create_child_job_submission(&graph, &inputs)?;
    }
    Ok(())
}

#[task(name = "query::publish_hits")]
pub(crate) fn publish_hits_task(ctx: TaskContext) -> Result<(), TdlError> {
    let outputs = ctx
        .get_task_graph_outputs()?
        .context("missing batch outputs")
        .map_err(task_error)?;
    let [id] = outputs.as_slice() else {
        return Err(TdlError::ExecutionError(
            "expected one CLP query ID".to_owned(),
        ));
    };
    let job_id = rmp_serde::from_slice(id).map_err(task_error)?;
    runtime().block_on(publish_hits(job_id)).map_err(task_error)
}

async fn hits_collection(job_id: QueryJobId) -> anyhow::Result<Collection<Document>> {
    let mut options =
        parse_results_cache_uri(spider_task_executor_config().results_cache.uri().as_str()).await?;
    options.read_concern = Some(ReadConcern::local());
    options.selection_criteria = Some(SelectionCriteria::ReadPreference(ReadPreference::Primary));
    let client = Client::with_options(options)?;
    Ok(client
        .default_database()
        .context("results-cache URI requires a database")?
        .collection(&job_id.to_string()))
}

async fn cutoff(search: &TopNSearch) -> anyhow::Result<Option<i64>> {
    let collection = hits_collection(search.job_id).await?;
    let order = doc! {"timestamp": -1, "_id": 1};
    collection
        .create_index(IndexModel::builder().keys(order.clone()).build())
        .await?;
    let row = collection
        .find_one(search_document_filter())
        .sort(order)
        .skip(u64::from(search.limit.get() - 1))
        .projection(doc! {"timestamp": 1, "_id": 0})
        .await?;
    row.map(|row| {
        row.get_i64("timestamp")
            .context("timestamp must be a signed 64-bit integer")
    })
    .transpose()
}

async fn publish_hits(job_id: QueryJobId) -> anyhow::Result<()> {
    let config = spider_task_executor_config();
    let collection = hits_collection(job_id).await?;
    let pool = create_clp_db_mysql_pool(&config.database, &db_credentials_from_env()?, 1).await?;
    let mut tx = pool.begin().await?;
    let status: QueryJobStatus =
        sqlx::query_scalar("SELECT status FROM query_jobs WHERE id = ? FOR UPDATE")
            .bind(job_id)
            .fetch_one(&mut *tx)
            .await?;
    if status == QueryJobStatus::Running {
        let marker = doc! {"_id": HITS_READY_MARKER_ID};
        collection
            .replace_one(marker.clone(), marker)
            .upsert(true)
            .await?;
    }
    tx.commit().await?;
    Ok(())
}

const fn hits_are_final(nth_timestamp: Option<i64>, remaining_upper_bound: i64) -> bool {
    matches!(nth_timestamp, Some(timestamp) if timestamp > remaining_upper_bound)
}

fn task_error(error: impl std::fmt::Display) -> TdlError {
    TdlError::ExecutionError(format!("{error:#}"))
}

#[cfg(test)]
mod tests {
    use super::hits_are_final;

    #[test]
    fn a_tied_or_missing_nth_hit_keeps_the_search_open() {
        assert!(!hits_are_final(None, 12));
        assert!(!hits_are_final(Some(11), 12));
        assert!(!hits_are_final(Some(12), 12));
        assert!(hits_are_final(Some(13), 12));
    }
}
