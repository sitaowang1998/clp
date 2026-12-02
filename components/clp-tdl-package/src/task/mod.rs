//! The task implementations this package registers with Spider.

pub mod compression;
pub mod query;
pub mod utils;

use spider_core::types::id::JobId;
use spider_core::types::id::TaskId;
use spider_core::types::id::TaskInstanceId;
use spider_tdl::TaskContext;

struct TaskIdentity {
    job: JobId,
    task: TaskId,
    instance: TaskInstanceId,
}

impl From<&TaskContext> for TaskIdentity {
    fn from(ctx: &TaskContext) -> Self {
        Self {
            job: ctx.job_id(),
            task: ctx.task_id(),
            instance: ctx.task_instance_id(),
        }
    }
}
