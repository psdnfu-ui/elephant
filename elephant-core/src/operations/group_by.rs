//! group_by 操作：分组聚合。

use polars::prelude::*;

use elephant_interface::config::{AggregationDef, Step};
use crate::context::{Context, Dataset, ExecutionMode};
use elephant_interface::error::PipelineError;

/// 根据函数名构建聚合表达式。
fn build_agg_expr(agg: &AggregationDef) -> Result<Expr, PipelineError> {
    let col_expr = col(agg.column.as_str());

    let agg_expr = match agg.function.as_str() {
        "sum" => col_expr.sum(),
        "mean" => col_expr.mean(),
        "min" => col_expr.min(),
        "max" => col_expr.max(),
        "count" => col_expr.count(),
        "first" => col_expr.first(),
        "last" => col_expr.last(),
        "std" => col_expr.std(1),
        "var" => col_expr.var(1),
        "n_unique" => col_expr.n_unique(),
        "median" => col_expr.median(),
        "quantile" => {
            let q = agg.quantile.unwrap_or(0.5);
            col_expr.quantile(lit(q), QuantileMethod::default())
        }
        other => {
            return Err(PipelineError::UnsupportedOperation(format!(
                "未知聚合函数: '{}'",
                other
            )))
        }
    };

    Ok(agg_expr.alias(agg.alias.as_str()))
}

/// 执行 group_by 操作步骤。
pub fn execute(step: &Step, ctx: &mut Context) -> Result<(), PipelineError> {
    let group_columns = step
        .group_columns
        .as_ref()
        .ok_or_else(|| PipelineError::MissingField("group_by 操作缺少 group_columns 字段".into()))?;

    let aggregations = step
        .aggregations
        .as_ref()
        .ok_or_else(|| PipelineError::MissingField("group_by 操作缺少 aggregations 字段".into()))?;

    let input = ctx.resolve_input(step.input.as_deref())?;

    // 构建分组列表达式
    let group_by_exprs: Vec<Expr> = group_columns.iter().map(|c| col(c.as_str())).collect();

    // 构建聚合表达式
    let agg_exprs: Vec<Expr> = aggregations
        .iter()
        .map(build_agg_expr)
        .collect::<Result<Vec<_>, _>>()?;

    let streaming = ctx.mode == ExecutionMode::Streaming
        || step.group_method.as_deref().unwrap_or("default") == "streaming";

    match input {
        Dataset::Eager(df) => {
            let mut plan = df.clone().lazy().group_by(&group_by_exprs).agg(&agg_exprs);
            if streaming { plan = plan.with_streaming(true); }
            let result = plan.collect()?;
            let alias = step.alias.clone().unwrap_or_else(|| "grouped".into());
            eprintln!("    分组后: {} 行", result.height());
            ctx.store(alias, Dataset::Eager(result));
        }
        Dataset::Lazy(lf) => {
            let mut plan = lf.clone().group_by(&group_by_exprs).agg(&agg_exprs);
            if streaming { plan = plan.with_streaming(true); }
            let alias = step.alias.clone().unwrap_or_else(|| "grouped".into());
            ctx.store(alias, Dataset::Lazy(plan));
        }
    }

    Ok(())
}
