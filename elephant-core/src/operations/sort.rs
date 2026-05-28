//! sort 操作：多列排序，支持 limit。
//!
//! 外排策略（v0.16.0）：
//! - Lazy/Streaming 路径：Polars 内部 `sort()` + `with_streaming(true)` 自动处理外排，
//!   大文件自动溢出到 POLARS_TEMP_DIR，无需额外实现。
//! - Eager 路径：`DataFrame::sort()` 为内存排序，仅用于小数据集（legacy 路径）。
//! - FileSet 路径：每个分片独立排序，单分片大小 < shard_size_mb，天然受控。

use polars::prelude::*;

use elephant_interface::config::Step;
use crate::context::{Context, Dataset};
use elephant_interface::error::PipelineError;

/// 执行 sort 操作步骤。
pub fn execute(step: &Step, ctx: &mut Context) -> Result<(), PipelineError> {
    let sort_by = step
        .by
        .as_ref()
        .ok_or_else(|| PipelineError::MissingField("sort 操作缺少 by 字段".into()))?;

    let input = ctx.resolve_input(step.input.as_deref())?;

    // 构建排序参数
    let by_column: Vec<String> = sort_by.iter().map(|s| s.column.clone()).collect();
    let descending: Vec<bool> = sort_by
        .iter()
        .map(|s| s.order.as_str() == "desc")
        .collect();

    match input {
        Dataset::Eager(df) => {
            let sorted = df.sort(
                &by_column,
                SortMultipleOptions::default()
                    .with_order_descending_multi(descending),
            )?;
            if let Some(limit) = step.limit {
                let limited = sorted.head(Some(limit));
                let alias = step.alias.clone().unwrap_or_else(|| "sorted".into());
                eprintln!("    排序后: {} 行 (limit={})", limited.height(), limit);
                ctx.store(alias, Dataset::Eager(limited));
            } else {
                let alias = step.alias.clone().unwrap_or_else(|| "sorted".into());
                eprintln!("    排序后: {} 行", sorted.height());
                ctx.store(alias, Dataset::Eager(sorted));
            }
        }
        Dataset::Lazy(lf) => {
            let sorted = lf.clone().sort(
                &by_column,
                SortMultipleOptions::default()
                    .with_order_descending_multi(descending),
            );
            let result = if let Some(limit) = step.limit {
                sorted.limit(limit as u32)
            } else {
                sorted
            };
            let alias = step.alias.clone().unwrap_or_else(|| "sorted".into());
            ctx.store(alias, Dataset::Lazy(result));
        }
    }

    Ok(())
}
