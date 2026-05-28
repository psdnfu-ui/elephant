//! cast 操作：列类型转换。

use polars::prelude::*;

use elephant_interface::config::Step;
use crate::context::{ExecutionContext, Dataset};
use elephant_interface::error::PipelineError;
use elephant_interface::types;

/// 执行 cast 操作步骤。
pub fn execute(step: &Step, ctx: &mut dyn ExecutionContext) -> Result<(), PipelineError> {
    let columns = step
        .columns
        .as_ref()
        .ok_or_else(|| PipelineError::MissingField("cast 操作缺少 columns 字段".into()))?;

    let strict = step.strict.unwrap_or(false);

    let input = ctx.resolve_input(step.input.as_deref())?;

    match input {
        Dataset::Eager(df) => {
            let mut result = df.clone();
            for (col_name, type_str) in columns {
                let dtype = types::str_to_dtype(type_str).ok_or_else(|| {
                    PipelineError::Type(format!(
                        "cast 未知类型: '{}' (列: '{}')",
                        type_str, col_name
                    ))
                })?;
                result = result
                    .clone()
                    .lazy()
                    .with_column(
                        col(col_name.as_str()).cast(dtype).alias(col_name.as_str()),
                    )
                    .collect()?;
            }
            let alias = step.alias.clone().unwrap_or_else(|| "casted".into());
            ctx.store(alias, Dataset::Eager(result));
        }
        Dataset::Lazy(lf) => {
            let mut result = lf.clone();
            for (col_name, type_str) in columns {
                let dtype = types::str_to_dtype(type_str).ok_or_else(|| {
                    PipelineError::Type(format!(
                        "cast 未知类型: '{}' (列: '{}')",
                        type_str, col_name
                    ))
                })?;
                if strict {
                    result = result.with_column(
                        col(col_name.as_str())
                            .strict_cast(dtype)
                            .alias(col_name.as_str()),
                    );
                } else {
                    result = result.with_column(
                        col(col_name.as_str()).cast(dtype).alias(col_name.as_str()),
                    );
                }
            }
            let alias = step.alias.clone().unwrap_or_else(|| "casted".into());
            ctx.store(alias, Dataset::Lazy(result));
        }
    }

    Ok(())
}
