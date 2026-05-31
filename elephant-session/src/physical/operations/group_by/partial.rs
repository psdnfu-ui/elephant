//! 单 batch partial 聚合。

use std::collections::HashMap;
use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, Float64Array, Int64Array, StringArray, UInt64Array,
};
use arrow::compute::take;
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use elephant_common::error::PipelineError;
use elephant_common::config::AggregationDef;

pub fn partial_agg_batch(
    batch: &RecordBatch,
    group_columns: &[String],
    aggregations: &[AggregationDef],
) -> Result<RecordBatch, PipelineError> {
    if batch.num_rows() == 0 {
        return Ok(batch.clone());
    }

    let mut groups: HashMap<Vec<u8>, Vec<usize>> = HashMap::new();
    for row in 0..batch.num_rows() {
        let key = row_key(batch, group_columns, row)?;
        groups.entry(key).or_default().push(row);
    }

    let mut out_cols: HashMap<String, Vec<Option<String>>> = HashMap::new();
    let mut out_nums: HashMap<String, Vec<f64>> = HashMap::new();
    let mut out_counts: HashMap<String, Vec<i64>> = HashMap::new();

    for col in group_columns {
        out_cols.insert(col.clone(), Vec::new());
    }
    for agg in aggregations {
        out_nums.insert(agg.alias.clone(), Vec::new());
        if agg.function == "count" || agg.function == "mean" {
            out_counts.insert(agg.alias.clone(), Vec::new());
        }
    }

    let mut keys_order: Vec<Vec<u8>> = groups.keys().cloned().collect();
    keys_order.sort();

    for key in keys_order {
        let rows = &groups[&key];
        let idx = UInt64Array::from(rows.iter().map(|&r| r as u64).collect::<Vec<_>>());

        for col in group_columns {
            let ci = batch.schema().index_of(col).map_err(|_| {
                PipelineError::Config(format!("group_by: 列 '{col}' 不存在"))
            })?;
            let taken = take(batch.column(ci).as_ref(), &idx, None).map_err(PipelineError::Arrow)?;
            let val = scalar_to_string(taken.as_ref(), 0)?;
            out_cols.get_mut(col).unwrap().push(val);
        }

        for agg in aggregations {
            if agg.function == "count" && agg.column == "*" {
                let v = rows.len() as f64;
                out_counts.get_mut(&agg.alias).unwrap().push(v as i64);
                out_nums.get_mut(&agg.alias).unwrap().push(v);
                continue;
            }
            let ci = batch.schema().index_of(&agg.column).map_err(|_| {
                PipelineError::Config(format!("group_by: 列 '{}' 不存在", agg.column))
            })?;
            let taken = take(batch.column(ci).as_ref(), &idx, None).map_err(PipelineError::Arrow)?;
            match agg.function.as_str() {
                "mean" => {
                    let sum = numeric_sum(taken.as_ref())?;
                    let cnt = non_null_count(taken.as_ref()) as i64;
                    out_nums.get_mut(&agg.alias).unwrap().push(sum);
                    out_counts.get_mut(&agg.alias).unwrap().push(cnt);
                }
                "count" => {
                    let v = non_null_count(taken.as_ref()) as f64;
                    out_counts.get_mut(&agg.alias).unwrap().push(v as i64);
                    out_nums.get_mut(&agg.alias).unwrap().push(v);
                }
                other => {
                    let v = apply_agg(other, taken.as_ref())?;
                    out_nums.get_mut(&agg.alias).unwrap().push(v);
                }
            }
        }
    }

    let mut fields: Vec<Field> = group_columns
        .iter()
        .map(|c| {
            Field::new(
                c.as_str(),
                batch
                    .schema()
                    .field(batch.schema().index_of(c).unwrap())
                    .data_type()
                    .clone(),
                true,
            )
        })
        .collect();
    let mut arrays: Vec<ArrayRef> = group_columns
        .iter()
        .map(|c| {
            let vals: Vec<Option<&str>> = out_cols[c]
                .iter()
                .map(|v| v.as_deref())
                .collect();
            Ok(Arc::new(StringArray::from(vals)) as ArrayRef)
        })
        .collect::<Result<Vec<_>, PipelineError>>()?;

    for agg in aggregations {
        if agg.function == "count" {
            fields.push(Field::new(agg.alias.as_str(), DataType::Int64, true));
            let vals = out_counts.get(&agg.alias).unwrap();
            arrays.push(Arc::new(Int64Array::from(vals.clone())) as ArrayRef);
        } else if agg.function == "mean" {
            fields.push(Field::new(agg.alias.as_str(), DataType::Float64, true));
            let vals = out_nums.get(&agg.alias).unwrap();
            arrays.push(Arc::new(Float64Array::from(vals.clone())) as ArrayRef);
            let cnt_name = mean_count_column(&agg.alias);
            fields.push(Field::new(cnt_name.as_str(), DataType::Int64, true));
            let cnts = out_counts.get(&agg.alias).unwrap();
            arrays.push(Arc::new(Int64Array::from(cnts.clone())) as ArrayRef);
        } else {
            fields.push(Field::new(agg.alias.as_str(), DataType::Float64, true));
            let vals = out_nums.get(&agg.alias).unwrap();
            arrays.push(Arc::new(Float64Array::from(vals.clone())) as ArrayRef);
        }
    }

    Ok(RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays)?)
}

fn row_key(
    batch: &RecordBatch,
    group_columns: &[String],
    row: usize,
) -> Result<Vec<u8>, PipelineError> {
    let mut key = Vec::new();
    for col in group_columns {
        let ci = batch
            .schema()
            .index_of(col)
            .map_err(|_| PipelineError::Config(format!("group_by: 列 '{col}' 不存在")))?;
        key.extend(col.as_bytes());
        key.push(0);
        key.extend(scalar_to_string(batch.column(ci).as_ref(), row)?.unwrap_or_default().as_bytes());
        key.push(1);
    }
    Ok(key)
}

fn scalar_to_string(arr: &dyn Array, idx: usize) -> Result<Option<String>, PipelineError> {
    if arr.is_null(idx) {
        return Ok(None);
    }
    match arr.data_type() {
        DataType::Utf8 => {
            let a = arr.as_any().downcast_ref::<StringArray>().unwrap();
            Ok(Some(a.value(idx).to_string()))
        }
        DataType::Int64 => {
            let a = arr.as_any().downcast_ref::<Int64Array>().unwrap();
            Ok(Some(a.value(idx).to_string()))
        }
        DataType::Float64 => {
            let a = arr.as_any().downcast_ref::<Float64Array>().unwrap();
            Ok(Some(a.value(idx).to_string()))
        }
        other => Err(PipelineError::Type(format!(
            "group_by: 不支持的分组列类型 {other:?}"
        ))),
    }
}

fn mean_count_column(alias: &str) -> String {
    format!("{alias}.__partial_n")
}

fn non_null_count(arr: &dyn Array) -> usize {
    (0..arr.len()).filter(|i| !arr.is_null(*i)).count()
}

fn apply_agg(function: &str, arr: &dyn Array) -> Result<f64, PipelineError> {
    match function {
        "sum" => numeric_sum(arr),
        "count" => Ok(non_null_count(arr) as f64),
        "min" => numeric_min(arr),
        "max" => numeric_max(arr),
        "first" => numeric_first(arr),
        "last" => numeric_last(arr),
        other => Err(PipelineError::Config(format!(
            "group_by: 暂不支持聚合函数 '{other}'"
        ))),
    }
}

fn numeric_sum(arr: &dyn Array) -> Result<f64, PipelineError> {
    let mut s = 0.0;
    for i in 0..arr.len() {
        if !arr.is_null(i) {
            s += get_f64(arr, i)?;
        }
    }
    Ok(s)
}

fn numeric_min(arr: &dyn Array) -> Result<f64, PipelineError> {
    let mut min = f64::INFINITY;
    let mut any = false;
    for i in 0..arr.len() {
        if !arr.is_null(i) {
            min = min.min(get_f64(arr, i)?);
            any = true;
        }
    }
    if any { Ok(min) } else { Ok(f64::NAN) }
}

fn numeric_max(arr: &dyn Array) -> Result<f64, PipelineError> {
    let mut max = f64::NEG_INFINITY;
    let mut any = false;
    for i in 0..arr.len() {
        if !arr.is_null(i) {
            max = max.max(get_f64(arr, i)?);
            any = true;
        }
    }
    if any { Ok(max) } else { Ok(f64::NAN) }
}

fn numeric_first(arr: &dyn Array) -> Result<f64, PipelineError> {
    for i in 0..arr.len() {
        if !arr.is_null(i) {
            return get_f64(arr, i);
        }
    }
    Ok(f64::NAN)
}

fn numeric_last(arr: &dyn Array) -> Result<f64, PipelineError> {
    for i in (0..arr.len()).rev() {
        if !arr.is_null(i) {
            return get_f64(arr, i);
        }
    }
    Ok(f64::NAN)
}

fn get_f64(arr: &dyn Array, i: usize) -> Result<f64, PipelineError> {
    match arr.data_type() {
        DataType::Int64 => Ok(arr.as_any().downcast_ref::<Int64Array>().unwrap().value(i) as f64),
        DataType::Float64 => Ok(arr.as_any().downcast_ref::<Float64Array>().unwrap().value(i)),
        DataType::Utf8 => Ok(arr
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(i)
            .parse()
            .unwrap_or(0.0)),
        other => Err(PipelineError::Type(format!(
            "group_by: 不支持的聚合列类型 {other:?}"
        ))),
    }
}
