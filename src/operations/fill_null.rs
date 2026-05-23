//! fill_null 操作：填充空值。

use std::collections::HashMap;

use polars::prelude::*;

use crate::config::Step;
use crate::context::{Context, Dataset};
use crate::error::PipelineError;

/// 将 YAML Value 转为 Polars lit 表达式。
fn yaml_to_lit(val: &serde_yaml::Value) -> Expr {
    match val {
        serde_yaml::Value::String(s) => lit(s.as_str()),
        serde_yaml::Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                lit(i)
            } else {
                lit(n.as_f64().unwrap_or(0.0))
            }
        }
        serde_yaml::Value::Bool(b) => lit(*b),
        serde_yaml::Value::Null => lit(NULL),
        _ => lit(NULL),
    }
}

/// 执行 fill_null 操作步骤。
pub fn execute(step: &Step, ctx: &mut Context) -> Result<(), PipelineError> {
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
                col(col_name.as_str()).fill_null(yaml_to_lit(val)),
            );
        }
    } else if let Some(ref val) = step.fill_value {
        let lit_expr = yaml_to_lit(val);
        let exprs: Vec<Expr> = lf
            .clone()
            .collect()?
            .get_column_names()
            .iter()
            .map(|c| col(c.to_string().as_str()).fill_null(lit_expr.clone()))
            .collect();
        lf = lf.select(&exprs);
    }
    Ok(lf)
}
