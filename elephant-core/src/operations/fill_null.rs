//! fill_null 操作：填充空值。


use polars::prelude::*;

use elephant_interface::config::Step;
use crate::context::{ExecutionContext, Dataset};
use elephant_interface::error::PipelineError;

/// 执行 fill_null 操作步骤。
pub fn execute(step: &Step, ctx: &mut dyn ExecutionContext) -> Result<(), PipelineError> {
    let input = ctx.resolve_input(step.input.as_deref())?;
    let alias = step.alias.clone().unwrap_or_else(|| "filled".into());

    match input {
        Dataset::Eager(df) => {
            let mut lf = df.clone().lazy();
            lf = build_fill_exprs(lf, step)?;
            let result = lf.collect()?;
            ctx.store(alias, Dataset::Eager(result));
        }
        Dataset::Lazy(lf) => {
            let lf = build_fill_exprs(lf.clone(), step)?;
            ctx.store(alias, Dataset::Lazy(lf));
        }
    }

    Ok(())
}

fn build_fill_exprs(mut lf: LazyFrame, step: &Step) -> Result<LazyFrame, PipelineError> {
    if let Some(ref values) = step.fill_values {
        for (col_name, val) in values {
            lf = lf.with_column(
                col(col_name.as_str()).fill_null(elephant_interface::types::yaml_value_to_lit(val)),
            );
        }
    } else if let Some(ref val) = step.fill_value {
        let lit_expr = elephant_interface::types::yaml_value_to_lit(val);
        // limit(0) 获取 schema 不取数据，避免全量 collect OOM
        let schema_df = lf.clone().limit(0).collect()?;
        let exprs: Vec<Expr> = schema_df
            .get_column_names()
            .iter()
            .map(|c| col(c.to_string().as_str()).fill_null(lit_expr.clone()))
            .collect();
        lf = lf.select(&exprs);
    }
    Ok(lf)
}
