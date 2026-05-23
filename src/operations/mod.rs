//! 操作模块：定义操作分发和执行。

pub mod cast;
pub mod collect;
pub mod dedup;
pub mod fill_null;
pub mod filter;
pub mod group_apply;
pub mod group_by;
pub mod join;
pub mod read;
pub mod rename;
pub mod sample;
pub mod sort;
pub mod transform;
pub mod union;
pub mod with_columns;
pub mod write;

use crate::config::Step;
use crate::context::Context;
use crate::error::PipelineError;

/// 执行一个操作步骤，返回更新后的上下文（或错误）。
pub fn execute_step(step: &Step, ctx: &mut Context) -> Result<(), PipelineError> {
    let op = step.operation.as_str();

    match op {
        "read" => read::execute(step, ctx),
        "collect" => collect::execute(step, ctx),
        "rename" => rename::execute(step, ctx),
        "filter" => filter::execute(step, ctx),
        "sort" => sort::execute(step, ctx),
        "group_by" => group_by::execute(step, ctx),
        "group_apply" => group_apply::execute(step, ctx),
        "join" => join::execute(step, ctx),
        "union" => union::execute(step, ctx),
        "cast" => cast::execute(step, ctx),
        "dedup" => dedup::execute(step, ctx),
        "fill_null" => fill_null::execute(step, ctx),
        "sample" => sample::execute(step, ctx),
        "transform" => transform::execute(step, ctx),
        "with_columns" => with_columns::execute(step, ctx),
        "write" => write::execute(step, ctx),
        other => Err(PipelineError::UnsupportedOperation(other.into())),
    }?;

    Ok(())
}

