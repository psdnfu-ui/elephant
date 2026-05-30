//! 条件评估（filter / transform if_else 共用）。

use arrow::array::{ArrayRef, BooleanArray};
use elephant_common::error::PipelineError;
use elephant_config::config::ConditionRule;

pub fn eval_cond(
    col: &ArrayRef,
    op: &str,
    val: &serde_yaml::Value,
    n: usize,
) -> Result<BooleanArray, PipelineError> {
    let r: Vec<bool> = (0..n)
        .map(|i| {
            if let Some(a) = col.as_any().downcast_ref::<arrow::array::Int64Array>() {
                let v = a.value(i);
                let tv = val.as_i64().unwrap_or(0);
                match op {
                    "eq" => v == tv,
                    "neq" => v != tv,
                    "gt" => v > tv,
                    "gte" => v >= tv,
                    "lt" => v < tv,
                    "lte" => v <= tv,
                    _ => true,
                }
            } else if let Some(a) = col.as_any().downcast_ref::<arrow::array::Float64Array>() {
                let v = a.value(i);
                let tv = val.as_f64().unwrap_or(0.0);
                match op {
                    "eq" => (v - tv).abs() < 1e-10,
                    "neq" => (v - tv).abs() >= 1e-10,
                    "gt" => v > tv,
                    "gte" => v >= tv,
                    "lt" => v < tv,
                    "lte" => v <= tv,
                    _ => true,
                }
            } else if let Some(a) = col.as_any().downcast_ref::<arrow::array::StringArray>() {
                let v = a.value(i);
                let tv = val.as_str().unwrap_or("");
                match op {
                    "eq" => v == tv,
                    "neq" => v != tv,
                    "contains" => v.contains(tv),
                    "startswith" => v.starts_with(tv),
                    "endswith" => v.ends_with(tv),
                    _ => true,
                }
            } else {
                true
            }
        })
        .collect();
    Ok(BooleanArray::from(r))
}

pub fn eval_condition_rule(
    batch: &arrow::record_batch::RecordBatch,
    rule: &ConditionRule,
) -> Result<BooleanArray, PipelineError> {
    let n = batch.num_rows();
    let ci = batch
        .schema()
        .index_of(&rule.column)
        .map_err(|_| PipelineError::Config(format!("列 '{}' 不存在", rule.column)))?;
    eval_cond(batch.column(ci), &rule.op, &rule.value, n)
}
