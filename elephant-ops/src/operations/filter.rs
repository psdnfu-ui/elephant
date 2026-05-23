//! filter 操作：按条件筛选行。

use polars::prelude::*;

use elephant_interface::config::{ConditionRule, Step};
use elephant_context::context::{Context, Dataset};
use elephant_interface::error::PipelineError;

/// 将单个条件规则转换为 Polars Expr。
fn condition_to_expr(rule: &ConditionRule) -> Result<Expr, PipelineError> {
    let col_expr = col(rule.column.as_str());

    let expr = match rule.op.as_str() {
        "eq" => {
            let lit = value_to_lit(&rule.value)?;
            col_expr.eq(lit)
        }
        "neq" => {
            let lit = value_to_lit(&rule.value)?;
            col_expr.neq(lit)
        }
        "gt" => {
            let lit = value_to_lit(&rule.value)?;
            col_expr.gt(lit)
        }
        "gte" => {
            let lit = value_to_lit(&rule.value)?;
            col_expr.gt_eq(lit)
        }
        "lt" => {
            let lit = value_to_lit(&rule.value)?;
            col_expr.lt(lit)
        }
        "lte" => {
            let lit = value_to_lit(&rule.value)?;
            col_expr.lt_eq(lit)
        }
        "between" => {
            let (lower, upper) = parse_pair(&rule.value)?;
            col_expr.clone().gt_eq(lower).and(col_expr.lt_eq(upper))
        }
        "isin" => {
            build_isin_expr(rule.column.as_str(), &rule.value)?
        }
        "contains" => {
            let s = value_to_string(&rule.value)?;
            col_expr.str().contains(lit(s), false)
        }
        "startswith" => {
            let s = value_to_string(&rule.value)?;
            col_expr.str().starts_with(lit(s))
        }
        "endswith" => {
            let s = value_to_string(&rule.value)?;
            col_expr.str().ends_with(lit(s))
        }
        "regex" => {
            let s = value_to_string(&rule.value)?;
            col_expr.str().contains(lit(s), true)
        }
        other => {
            return Err(PipelineError::UnsupportedOperation(format!(
                "未知筛选操作符: '{}'",
                other
            )))
        }
    };

    Ok(expr)
}

/// 将 serde_yaml::Value 转为 Polars Expr (Literal)。
fn value_to_lit(value: &serde_yaml::Value) -> Result<Expr, PipelineError> {
    use serde_yaml::Value;

    match value {
        Value::String(s) => Ok(lit(s.as_str())),
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                Ok(lit(i))
            } else if let Some(f) = n.as_f64() {
                Ok(lit(f))
            } else {
                Err(PipelineError::UnsupportedConditionValue(format!(
                    "无法转换数字: {}",
                    n
                )))
            }
        }
        Value::Bool(b) => Ok(lit(*b)),
        Value::Null => Ok(lit(NULL)),
        Value::Mapping(_) => Err(PipelineError::UnsupportedConditionValue(
            "不支持 Mapping 类型作为条件值".into(),
        )),
        Value::Sequence(_) => Err(PipelineError::UnsupportedConditionValue(
            "Sequence 类型请使用 isin / between 操作符".into(),
        )),
        Value::Tagged(t) => Err(PipelineError::UnsupportedConditionValue(format!(
            "不支持 Tagged 类型: {}",
            t.tag
        ))),
    }
}

fn value_to_string(value: &serde_yaml::Value) -> Result<String, PipelineError> {
    match value {
        serde_yaml::Value::String(s) => Ok(s.clone()),
        other => Err(PipelineError::UnsupportedConditionValue(format!(
            "期望字符串值，得到: {:?}",
            other
        ))),
    }
}

/// 解析一对值 [lower, upper]，用于 between。
fn parse_pair(value: &serde_yaml::Value) -> Result<(Expr, Expr), PipelineError> {
    match value {
        serde_yaml::Value::Sequence(seq) if seq.len() == 2 => {
            let lower = value_to_lit(&seq[0])?;
            let upper = value_to_lit(&seq[1])?;
            Ok((lower, upper))
        }
        other => Err(PipelineError::UnsupportedConditionValue(format!(
            "between 需要 [lower, upper] 序列，得到: {:?}",
            other
        ))),
    }
}

/// 构建 isin 表达式（通过 OR 链，兼容 Polars 0.46）。
fn build_isin_expr(column: &str, value: &serde_yaml::Value) -> Result<Expr, PipelineError> {
    match value {
        serde_yaml::Value::Sequence(seq) => {
            if seq.is_empty() {
                return Err(PipelineError::Operation("isin 列表为空".into()));
            }
            let mut iter = seq.iter();
            let first_lit = value_to_lit(iter.next().unwrap())?;
            let mut expr = col(column).eq(first_lit);
            for v in iter {
                let lit = value_to_lit(v)?;
                expr = expr.or(col(column).eq(lit));
            }
            Ok(expr)
        }
        other => Err(PipelineError::UnsupportedConditionValue(format!(
            "isin 需要列表值，得到: {:?}",
            other
        ))),
    }
}

/// 构建条件表达式（支持 AND / OR 组合）。
fn build_filter_expr(conditions: &[ConditionRule], logic: &str) -> Result<Expr, PipelineError> {
    let exprs: Vec<Expr> = conditions
        .iter()
        .map(condition_to_expr)
        .collect::<Result<Vec<_>, _>>()?;

    if exprs.is_empty() {
        return Err(PipelineError::Operation("筛选条件列表为空".into()));
    }

    let mut iter = exprs.into_iter();
    let first = iter.next().unwrap();

    match logic {
        "or" => Ok(iter.fold(first, |acc, e| acc.or(e))),
        _ => Ok(iter.fold(first, |acc, e| acc.and(e))),
    }
}

/// 执行 filter 操作步骤。
pub fn execute(step: &Step, ctx: &mut Context) -> Result<(), PipelineError> {
    let conditions = step
        .conditions
        .as_ref()
        .ok_or_else(|| PipelineError::MissingField("filter 操作缺少 conditions 字段".into()))?;

    let logic = step.logic.as_deref().unwrap_or("and");

    let input = ctx.resolve_input(step.input.as_deref())?;

    let filter_expr = build_filter_expr(conditions, logic)?;

    match input {
        Dataset::Eager(df) => {
            let filtered = df.clone().lazy().filter(filter_expr).collect()?;
            let alias = step
                .alias
                .clone()
                .unwrap_or_else(|| "filtered".into());
            eprintln!("    筛选后: {} 行", filtered.height());
            ctx.store(alias, Dataset::Eager(filtered));
        }
        Dataset::Lazy(lf) => {
            let filtered = lf.clone().filter(filter_expr);
            let alias = step
                .alias
                .clone()
                .unwrap_or_else(|| "filtered".into());
            ctx.store(alias, Dataset::Lazy(filtered));
        }
    }

    Ok(())
}
