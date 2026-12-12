//! Coordination for CLP query jobs.

mod cancellation_monitor;
pub mod coordination;
mod error;
pub mod job_handle;
mod spider_job_submitter;

pub use error::Error;

const UPDATE_TERMINAL_JOB: &str = const_format::formatcp!(
    "UPDATE `{table}` SET `status` = ?, `status_msg` = ?, `duration` = COALESCE(GREATEST(0, \
     TIMESTAMPDIFF(MICROSECOND, `start_time`, CURRENT_TIMESTAMP(3))), 0) / 1000000.0 WHERE `id` = \
     ?",
    table = clp_rust_utils::job_config::QUERY_JOBS_TABLE_NAME,
);
