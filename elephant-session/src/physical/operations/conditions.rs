//! 条件评估（filter / transform if_else 共用）。

use arrow::array::{ArrayRef, BooleanArray};
use elephant_common::error::PipelineError;
use elephant_common::config::ConditionRule;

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
                let tv = yaml_as_i64(val).unwrap_or(0);
                int_compare(v, tv, op)
            } else if let Some(a) = col.as_any().downcast_ref::<arrow::array::Float64Array>() {
                let v = a.value(i);
                let tv = yaml_as_f64(val).unwrap_or(0.0);
                float_compare(v, tv, op)
            } else if let Some(a) = col.as_any().downcast_ref::<arrow::array::StringArray>() {
                let v = a.value(i);
                let tv = val.as_str().unwrap_or("");
                match op {
                    "eq" => v == tv,
                    "neq" => v != tv,
                    "contains" => v.contains(tv),
                    "startswith" => v.starts_with(tv),
                    "endswith" => v.ends_with(tv),
                    _ => false,
                }
            } else {
                false
            }
        })
        .collect();
    Ok(BooleanArray::from(r))
}

fn yaml_as_i64(val: &serde_yaml::Value) -> Option<i64> {
    val.as_i64()
        .or_else(|| val.as_u64().map(|n| n as i64))
        .or_else(|| val.as_f64().map(|f| f as i64))
}

fn yaml_as_f64(val: &serde_yaml::Value) -> Option<f64> {
    val.as_f64()
        .or_else(|| val.as_i64().map(|n| n as f64))
        .or_else(|| val.as_u64().map(|n| n as f64))
}

fn int_compare(v: i64, tv: i64, op: &str) -> bool {
    match op {
        "eq" => v == tv,
        "neq" => v != tv,
        "gt" => v > tv,
        "gte" => v >= tv,
        "lt" => v < tv,
        "lte" => v <= tv,
        _ => false,
    }
}

fn float_compare(v: f64, tv: f64, op: &str) -> bool {
    match op {
        "eq" => (v - tv).abs() < 1e-10,
        "neq" => (v - tv).abs() >= 1e-10,
        "gt" => v > tv,
        "gte" => v >= tv,
        "lt" => v < tv,
        "lte" => v <= tv,
        _ => false,
    }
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

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::{ArrayRef, Int64Array};

    use super::eval_cond;

    #[test]
    fn gt_on_int64_column() {
        let arr = Arc::new(Int64Array::from(vec![4, 3, 2, 2])) as ArrayRef;
        let val = serde_yaml::Value::Number(2.into());
        let mask = eval_cond(&arr, "gt", &val, 4).unwrap();
        let expected = [true, true, false, false];
        for (i, exp) in expected.iter().enumerate() {
            assert_eq!(mask.value(i), *exp, "row {i}");
        }
    }
}
