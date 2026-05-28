//! dedup 操作：三种策略。
//! - **direct**：HashSet 去重
//! - **sort**：排序 → 相邻行去重（spill）
//! - **bucket**：hash 分桶 → sort → dedup

use polars::prelude::*;

use elephant_interface::config::Step;
use crate::context::{ExecutionContext, Dataset};
use elephant_interface::error::PipelineError;

pub fn execute(step: &Step, ctx: &mut dyn ExecutionContext) -> Result<(), PipelineError> {
    let subset = step.subset.as_ref()
        .ok_or_else(|| PipelineError::MissingField("dedup 需要 subset".into()))?;
    let keep = match step.keep.as_str() { "last" => UniqueKeepStrategy::Last, _ => UniqueKeepStrategy::First };
    let method = step.dedup_method.as_deref().unwrap_or("auto");
    let method = if method == "auto" { "sort" } else { method };

    let input = ctx.resolve_input(step.input.as_deref())?;
    let alias = step.alias.clone().unwrap_or_else(|| "deduped".into());

    match method {
        "direct" => {
            match input {
                Dataset::Eager(df) => {
                    let r = df.unique_stable(Some(&subset), keep, None)?;
                    ctx.log().info(&format!("去重后: {} 行", r.height()));
                    ctx.store(alias, Dataset::Eager(r));
                }
                Dataset::Lazy(lf) => {
                    ctx.store(alias, Dataset::Lazy(lf.clone().unique(Some(subset.to_vec()), keep)));
                }
            }
        }
        "sort" => {
            match input {
                Dataset::Eager(df) => {
                    // Eager sort 模式：转 Lazy 利用外部排序
                    let lf = df.clone().lazy();
                    let sort_exprs: Vec<Expr> = subset.iter()
                        .map(|c| col(c.as_str()).sort(Default::default()))
                        .collect();
                    let r = lf.sort_by_exprs(&sort_exprs, SortMultipleOptions::default())
                        .unique(Some(subset.to_vec()), keep)
                        .collect()?;
                    ctx.log().info(&format!("sort→去重后: {} 行", r.height()));
                    ctx.store(alias, Dataset::Eager(r));
                }
                Dataset::Lazy(lf) => {
                    let sort_exprs: Vec<Expr> = subset.iter()
                        .map(|c| col(c.as_str()).sort(Default::default()))
                        .collect();
                    let lf = lf.clone().sort_by_exprs(&sort_exprs, SortMultipleOptions::default())
                        .unique(Some(subset.to_vec()), keep);
                    ctx.store(alias, Dataset::Lazy(lf));
                }
            }
        }
        "bucket" => {
            let n_buckets = step.bucket_count.unwrap_or(256) as u64;
            let concat_cols: Vec<Expr> = subset.iter().map(|c| col(c.as_str())).collect();
            let bucket_expr = concat_str(concat_cols, "", true).hash(0, 0, 0, 0) % lit(n_buckets);

            match input {
                Dataset::Eager(df) => {
                    let lf = df.clone().lazy().with_column(bucket_expr.alias("_bucket"));
                    let sort_exprs: Vec<Expr> = std::iter::once(col("_bucket").sort(Default::default()))
                        .chain(subset.iter().map(|c| col(c.as_str()).sort(Default::default())))
                        .collect();
                    let lf = lf.clone().sort_by_exprs(&sort_exprs, SortMultipleOptions::default())
                        .unique(Some(subset.to_vec()), keep);
                    let r = lf.collect()?;
                    ctx.log().info(&format!("bucket→sort→去重后: {} 行", r.height()));
                    ctx.store(alias, Dataset::Eager(r));
                }
                Dataset::Lazy(lf) => {
                    let lf = lf.clone().with_column(bucket_expr.alias("_bucket"));
                    let sort_exprs: Vec<Expr> = std::iter::once(col("_bucket").sort(Default::default()))
                        .chain(subset.iter().map(|c| col(c.as_str()).sort(Default::default())))
                        .collect();
                    let lf = lf.clone().sort_by_exprs(&sort_exprs, SortMultipleOptions::default())
                        .unique(Some(subset.to_vec()), keep);
                    ctx.store(alias, Dataset::Lazy(lf));
                }
            }
        }
        other => return Err(PipelineError::Config(format!("未知 dedup 方法: {}", other))),
    }
    Ok(())
}
