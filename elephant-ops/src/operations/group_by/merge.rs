//! 合并 partial 聚合结果。

use std::collections::HashMap;
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, Float64Array, Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use elephant_common::error::PipelineError;
use elephant_common::{FileSet, GroupMeta};
use elephant_config::config::AggregationDef;
use elephant_storage::batch_stream;

pub fn merge_from_group_meta(
    partial_fs: &FileSet,
    meta: &GroupMeta,
) -> Result<RecordBatch, PipelineError> {
    let aggs: Vec<AggregationDef> = meta
        .aggregations
        .iter()
        .map(|a| AggregationDef {
            column: a.column.clone(),
            function: a.function.clone(),
            alias: a.alias.clone(),
            quantile: None,
        })
        .collect();
    merge_partial_fileset(partial_fs, &meta.group_columns, &aggs)
}

pub fn merge_partial_fileset(
    partial_fs: &FileSet,
    group_columns: &[String],
    aggregations: &[AggregationDef],
) -> Result<RecordBatch, PipelineError> {
    let mut acc: HashMap<Vec<u8>, MergeRow> = HashMap::new();

    for path in partial_fs.files() {
        let stream = batch_stream::stream_shard_file(path)?;
        for batch in stream {
            merge_batch_into(&mut acc, &batch?, group_columns, aggregations)?;
        }
    }

    build_merged_batch(acc, group_columns, aggregations)
}

struct MergeRow {
    group_vals: Vec<String>,
    nums: HashMap<String, f64>,
    counts: HashMap<String, i64>,
}

fn merge_batch_into(
    acc: &mut HashMap<Vec<u8>, MergeRow>,
    batch: &RecordBatch,
    group_columns: &[String],
    aggregations: &[AggregationDef],
) -> Result<(), PipelineError> {
    for row in 0..batch.num_rows() {
        let key = row_key(batch, group_columns, row)?;
        let entry = acc.entry(key).or_insert_with(|| MergeRow {
            group_vals: group_columns
                .iter()
                .map(|c| {
                    let ci = batch.schema().index_of(c).unwrap();
                    cell_to_string(batch.column(ci).as_ref(), row).unwrap_or_default()
                })
                .collect(),
            nums: HashMap::new(),
            counts: HashMap::new(),
        });

        for agg in aggregations {
            let ci = batch.schema().index_of(&agg.alias).map_err(|_| {
                PipelineError::Config(format!("merge: 列 '{}' 不存在", agg.alias))
            })?;
            let v = cell_to_f64(batch.column(ci).as_ref(), row)?;
            match agg.function.as_str() {
                "sum" | "mean" => {
                    *entry.nums.entry(agg.alias.clone()).or_insert(0.0) += v;
                }
                "count" => {
                    *entry.counts.entry(agg.alias.clone()).or_insert(0) += v as i64;
                }
                "min" => {
                    entry
                        .nums
                        .entry(agg.alias.clone())
                        .and_modify(|m| *m = m.min(v))
                        .or_insert(v);
                }
                "max" => {
                    entry
                        .nums
                        .entry(agg.alias.clone())
                        .and_modify(|m| *m = m.max(v))
                        .or_insert(v);
                }
                "first" => {
                    entry.nums.entry(agg.alias.clone()).or_insert(v);
                }
                "last" => {
                    entry.nums.insert(agg.alias.clone(), v);
                }
                other => {
                    return Err(PipelineError::Config(format!(
                        "merge: 不支持的聚合 '{other}'"
                    )))
                }
            }
        }
    }
    Ok(())
}

fn build_merged_batch(
    acc: HashMap<Vec<u8>, MergeRow>,
    group_columns: &[String],
    aggregations: &[AggregationDef],
) -> Result<RecordBatch, PipelineError> {
    if acc.is_empty() {
        return Ok(RecordBatch::new_empty(Arc::new(Schema::empty())));
    }

    let mut keys: Vec<Vec<u8>> = acc.keys().cloned().collect();
    keys.sort();

    let mut fields: Vec<Field> = group_columns
        .iter()
        .map(|c| Field::new(c.as_str(), DataType::Utf8, true))
        .collect();
    let mut arrays: Vec<ArrayRef> = group_columns
        .iter()
        .map(|c| {
            let col_idx = group_columns.iter().position(|x| x == c).unwrap();
            let vals: Vec<Option<&str>> = keys
                .iter()
                .map(|k| {
                    acc.get(k)
                        .map(|r| r.group_vals[col_idx].as_str())
                        .filter(|s| !s.is_empty())
                })
                .collect();
            Ok(Arc::new(StringArray::from(vals)) as ArrayRef)
        })
        .collect::<Result<Vec<_>, PipelineError>>()?;

    for agg in aggregations {
        if agg.function == "count" {
            fields.push(Field::new(agg.alias.as_str(), DataType::Int64, true));
            let vals: Vec<i64> = keys
                .iter()
                .map(|k| acc.get(k).and_then(|r| r.counts.get(&agg.alias).copied()).unwrap_or(0))
                .collect();
            arrays.push(Arc::new(Int64Array::from(vals)) as ArrayRef);
        } else {
            fields.push(Field::new(agg.alias.as_str(), DataType::Float64, true));
            let vals: Vec<f64> = keys
                .iter()
                .map(|k| acc.get(k).and_then(|r| r.nums.get(&agg.alias).copied()).unwrap_or(f64::NAN))
                .collect();
            arrays.push(Arc::new(Float64Array::from(vals)) as ArrayRef);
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
            .map_err(|_| PipelineError::Config(format!("列 '{col}' 不存在")))?;
        key.extend(col.as_bytes());
        key.push(0);
        key.extend(cell_to_string(batch.column(ci).as_ref(), row)?.as_bytes());
        key.push(1);
    }
    Ok(key)
}

fn cell_to_string(arr: &dyn Array, row: usize) -> Result<String, PipelineError> {
    if arr.is_null(row) {
        return Ok(String::new());
    }
    match arr.data_type() {
        DataType::Utf8 => Ok(arr.as_any().downcast_ref::<StringArray>().unwrap().value(row).to_string()),
        DataType::Int64 => Ok(arr.as_any().downcast_ref::<Int64Array>().unwrap().value(row).to_string()),
        DataType::Float64 => Ok(arr.as_any().downcast_ref::<Float64Array>().unwrap().value(row).to_string()),
        other => Err(PipelineError::Type(format!("merge: 不支持的类型 {other:?}"))),
    }
}

fn cell_to_f64(arr: &dyn Array, row: usize) -> Result<f64, PipelineError> {
    if arr.is_null(row) {
        return Ok(f64::NAN);
    }
    match arr.data_type() {
        DataType::Int64 => Ok(arr.as_any().downcast_ref::<Int64Array>().unwrap().value(row) as f64),
        DataType::Float64 => Ok(arr.as_any().downcast_ref::<Float64Array>().unwrap().value(row)),
        DataType::Utf8 => Ok(arr
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(row)
            .parse()
            .unwrap_or(0.0)),
        other => Err(PipelineError::Type(format!("merge: 不支持的类型 {other:?}"))),
    }
}
