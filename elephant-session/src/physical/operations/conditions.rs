//! 条件评估（filter / transform if_else 共用）。

use std::collections::HashSet;

use arrow::array::{Array, ArrayRef, BooleanArray, Int64Array, StringArray};
use arrow::record_batch::RecordBatch;
use elephant_common::error::PipelineError;
use elephant_common::config::ConditionRule;
use elephant_common::FileSet;

pub fn eval_cond(
    col: &ArrayRef,
    op: &str,
    val: &serde_yaml::Value,
    n: usize,
) -> Result<BooleanArray, PipelineError> {
    let r: Vec<bool> = (0..n)
        .map(|i| eval_cell(col, op, val, i))
        .collect();
    Ok(BooleanArray::from(r))
}

fn eval_cell(col: &ArrayRef, op: &str, val: &serde_yaml::Value, i: usize) -> bool {
    if let Some(a) = col.as_any().downcast_ref::<Int64Array>() {
        let v = a.value(i);
        if op == "isin" || op == "notin" {
            let in_set = int_in_sequence(v, val);
            return if op == "isin" { in_set } else { !in_set };
        }
        let tv = yaml_as_i64(val).unwrap_or(0);
        return int_compare(v, tv, op);
    }
    if let Some(a) = col.as_any().downcast_ref::<arrow::array::Float64Array>() {
        let v = a.value(i);
        if op == "isin" || op == "notin" {
            let in_set = float_in_sequence(v, val);
            return if op == "isin" { in_set } else { !in_set };
        }
        let tv = yaml_as_f64(val).unwrap_or(0.0);
        return float_compare(v, tv, op);
    }
    if let Some(a) = col.as_any().downcast_ref::<StringArray>() {
        let v = a.value(i);
        if op == "isin" || op == "notin" {
            let in_set = str_in_sequence(v, val);
            return if op == "isin" { in_set } else { !in_set };
        }
        let tv = val.as_str().unwrap_or("");
        return match op {
            "eq" => v == tv,
            "neq" => v != tv,
            "contains" => v.contains(tv),
            "startswith" => v.starts_with(tv),
            "endswith" => v.ends_with(tv),
            _ => false,
        };
    }
    false
}

fn str_in_sequence(v: &str, val: &serde_yaml::Value) -> bool {
    val.as_sequence()
        .map(|seq| seq.iter().any(|item| item.as_str().map(|s| s == v).unwrap_or(false)))
        .unwrap_or(false)
}

fn int_in_sequence(v: i64, val: &serde_yaml::Value) -> bool {
    val.as_sequence()
        .map(|seq| seq.iter().any(|item| yaml_as_i64(item).map(|n| n == v).unwrap_or(false)))
        .unwrap_or(false)
}

fn float_in_sequence(v: f64, val: &serde_yaml::Value) -> bool {
    val.as_sequence()
        .map(|seq| {
            seq.iter()
                .any(|item| yaml_as_f64(item).map(|n| (n - v).abs() < 1e-10).unwrap_or(false))
        })
        .unwrap_or(false)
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
    batch: &RecordBatch,
    rule: &ConditionRule,
) -> Result<BooleanArray, PipelineError> {
    let n = batch.num_rows();
    let ci = batch
        .schema()
        .index_of(&rule.column)
        .map_err(|_| PipelineError::Config(format!("列 '{}' 不存在", rule.column)))?;
    if (rule.op == "isin" || rule.op == "notin") && !rule.value.is_sequence() {
        return Err(PipelineError::Config(format!(
            "op '{}' requires sequence value",
            rule.op
        )));
    }
    eval_cond(batch.column(ci), &rule.op, &rule.value, n)
}

/// 从物化分片中收集单列 distinct 值（供 IN 子查询过滤）。
pub fn collect_distinct_yaml_values(
    fs: &FileSet,
    column: &str,
) -> Result<Vec<serde_yaml::Value>, PipelineError> {
    let mut seen = HashSet::<String>::new();
    let mut out = Vec::new();

    for path in fs.files() {
        let file = std::fs::File::open(path)
            .map_err(|e| PipelineError::Config(format!("打开 {} 失败: {e}", path.display())))?;
        let builder = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(file)
            .map_err(|e| PipelineError::Config(format!("读取 parquet {} 失败: {e}", path.display())))?;
        let reader = builder
            .build()
            .map_err(|e| PipelineError::Config(format!("构建 reader {} 失败: {e}", path.display())))?;
        for batch in reader {
            let batch = batch
                .map_err(|e| PipelineError::Config(format!("读取 batch 失败: {e}")))?;
            append_distinct_from_batch(&batch, column, &mut seen, &mut out)?;
        }
    }
    Ok(out)
}

fn append_distinct_from_batch(
    batch: &RecordBatch,
    column: &str,
    seen: &mut HashSet<String>,
    out: &mut Vec<serde_yaml::Value>,
) -> Result<(), PipelineError> {
    let ci = batch
        .schema()
        .index_of(column)
        .map_err(|_| PipelineError::Config(format!("子查询结果列 '{column}' 不存在")))?;
    let col = batch.column(ci);
    if let Some(arr) = col.as_any().downcast_ref::<Int64Array>() {
        for i in 0..arr.len() {
            if arr.is_null(i) {
                continue;
            }
            let key = format!("i:{}", arr.value(i));
            if seen.insert(key) {
                out.push(serde_yaml::Value::Number(arr.value(i).into()));
            }
        }
    } else if let Some(arr) = col.as_any().downcast_ref::<arrow::array::Float64Array>() {
        for i in 0..arr.len() {
            if arr.is_null(i) {
                continue;
            }
            let v = arr.value(i);
            let key = format!("f:{v}");
            if seen.insert(key) {
                out.push(serde_yaml::Value::Number(
                    serde_yaml::Number::from(v),
                ));
            }
        }
    } else if let Some(arr) = col.as_any().downcast_ref::<StringArray>() {
        for i in 0..arr.len() {
            if arr.is_null(i) {
                continue;
            }
            let v = arr.value(i);
            if seen.insert(format!("s:{v}")) {
                out.push(serde_yaml::Value::String(v.to_string()));
            }
        }
    } else {
        return Err(PipelineError::Config(format!(
            "子查询列 '{column}' 类型不支持 IN 过滤"
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::{ArrayRef, Int64Array, StringArray};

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

    #[test]
    fn isin_and_notin_string() {
        let arr = Arc::new(StringArray::from(vec!["A", "B", "C"])) as ArrayRef;
        let val = serde_yaml::Value::Sequence(vec![
            serde_yaml::Value::String("A".into()),
            serde_yaml::Value::String("C".into()),
        ]);
        let isin = eval_cond(&arr, "isin", &val, 3).unwrap();
        assert_eq!(isin.value(0), true);
        assert_eq!(isin.value(1), false);
        assert_eq!(isin.value(2), true);
        let notin = eval_cond(&arr, "notin", &val, 3).unwrap();
        assert_eq!(notin.value(0), false);
        assert_eq!(notin.value(1), true);
        assert_eq!(notin.value(2), false);
    }

    #[test]
    fn isin_and_notin_int64() {
        let arr = Arc::new(Int64Array::from(vec![1, 2, 3])) as ArrayRef;
        let val = serde_yaml::Value::Sequence(vec![
            serde_yaml::Value::Number(2.into()),
            serde_yaml::Value::Number(4.into()),
        ]);
        let isin = eval_cond(&arr, "isin", &val, 3).unwrap();
        assert_eq!(isin.value(0), false);
        assert_eq!(isin.value(1), true);
        assert_eq!(isin.value(2), false);
        let empty = serde_yaml::Value::Sequence(vec![]);
        let isin_empty = eval_cond(&arr, "isin", &empty, 3).unwrap();
        assert!(!isin_empty.value(0));
        assert!(!isin_empty.value(1));
        assert!(!isin_empty.value(2));
        let notin_empty = eval_cond(&arr, "notin", &empty, 3).unwrap();
        assert!(notin_empty.value(0));
        assert!(notin_empty.value(1));
        assert!(notin_empty.value(2));
    }
}
