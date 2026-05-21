//! dedup 操作：根据指定字段去重。

use polars::prelude::*;

use crate::config::Step;
use crate::context::{Context, Dataset};
use crate::error::PipelineError;

/// 执行 dedup 操作步骤。
pub fn execute(step: &Step, ctx: &mut Context) -> Result<(), PipelineError> {
    let subset = step
        .subset
        .as_ref()
        .ok_or_else(|| PipelineError::MissingField("dedup 操作缺少 subset 字段".into()))?;

    let keep_strategy = match step.keep.as_str() {
        "last" => UniqueKeepStrategy::Last,
        _ => UniqueKeepStrategy::First,
    };

    let input = ctx.resolve_input(step.input.as_deref())?;

    match input {
        Dataset::Eager(df) => {
            let result = df.unique_stable(
                Some(subset.as_slice()),
                keep_strategy,
                None,
            )?;
            let alias = step.alias.clone().unwrap_or_else(|| "deduped".into());
            ctx.logger.info(&format!("去重后: {} 行", result.height()));
            ctx.store(alias, Dataset::Eager(result));
        }
        Dataset::Lazy(lf) => {
            let result = lf.clone().unique(
                Some(subset.clone()),
                keep_strategy,
            );
            let alias = step.alias.clone().unwrap_or_else(|| "deduped".into());
            ctx.store(alias, Dataset::Lazy(result));
        }
    }

    Ok(())
}
