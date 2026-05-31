//! 合并 partial 聚合结果。

use std::collections::HashMap;
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, Float64Array, Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use elephant_common::error::PipelineError;
use elephant_common::{FileSet, GroupMeta};
use elephant_common::config::AggregationDef;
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
            match agg.function.as_str() {
                "mean" => {
                    let sum_ci = batch.schema().index_of(&agg.alias).map_err(|_| {
                        PipelineError::Config(format!("merge: 列 '{}' 不存在", agg.alias))
                    })?;
                    let sum_v = cell_to_f64(batch.column(sum_ci).as_ref(), row)?;
                    *entry.nums.entry(agg.alias.clone()).or_insert(0.0) += sum_v;

                    let cnt_name = mean_count_column(&agg.alias);
                    let cnt_ci = batch.schema().index_of(&cnt_name).map_err(|_| {
                        PipelineError::Config(format!("merge: 列 '{cnt_name}' 不存在"))
                    })?;
                    let cnt_v = cell_to_i64(batch.column(cnt_ci).as_ref(), row)?;
                    *entry.counts.entry(agg.alias.clone()).or_insert(0) += cnt_v;
                }
                _ => {
                    let ci = batch.schema().index_of(&agg.alias).map_err(|_| {
                        PipelineError::Config(format!("merge: 列 '{}' 不存在", agg.alias))
                    })?;
                    let v = cell_to_f64(batch.column(ci).as_ref(), row)?;
                    match agg.function.as_str() {
                        "sum" => {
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
        } else if agg.function == "mean" {
            fields.push(Field::new(agg.alias.as_str(), DataType::Float64, true));
            let vals: Vec<f64> = keys
                .iter()
                .map(|k| {
                    let row = acc.get(k)?;
                    let sum = row.nums.get(&agg.alias).copied().unwrap_or(0.0);
                    let cnt = row.counts.get(&agg.alias).copied().unwrap_or(0);
                    if cnt > 0 {
                        Some(sum / cnt as f64)
                    } else {
                        None
                    }
                })
                .map(|v| v.unwrap_or(f64::NAN))
                .collect();
            arrays.push(Arc::new(Float64Array::from(vals)) as ArrayRef);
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

fn mean_count_column(alias: &str) -> String {
    format!("{alias}.__partial_n")
}

fn cell_to_i64(arr: &dyn Array, row: usize) -> Result<i64, PipelineError> {
    if arr.is_null(row) {
        return Ok(0);
    }
    match arr.data_type() {
        DataType::Int64 => Ok(arr.as_any().downcast_ref::<Int64Array>().unwrap().value(row)),
        DataType::Float64 => Ok(arr.as_any().downcast_ref::<Float64Array>().unwrap().value(row) as i64),
        other => Err(PipelineError::Type(format!("merge: 不支持的 count 类型 {other:?}"))),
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

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::{Float64Array, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    use elephant_common::config::AggregationDef;

    use super::{mean_count_column, merge_partial_fileset};
    use crate::physical::operations::group_by::partial::partial_agg_batch;

    fn agg(alias: &str, function: &str, column: &str) -> AggregationDef {
        AggregationDef {
            column: column.into(),
            function: function.into(),
            alias: alias.into(),
            quantile: None,
        }
    }

    #[test]
    fn merge_mean_accumulates_sum_and_count() {
        let group_columns = vec!["customer".into()];
        let aggs = vec![agg("avg_price", "mean", "price")];

        let schema = Arc::new(Schema::new(vec![
            Field::new("customer", DataType::Utf8, true),
            Field::new("price", DataType::Float64, true),
        ]));
        let batch_a = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from(vec!["北京客户", "北京客户"])) as _,
                Arc::new(Float64Array::from(vec![100.0, 300.0])) as _,
            ],
        )
        .unwrap();
        let batch_b = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["北京客户", "上海客户"])) as _,
                Arc::new(Float64Array::from(vec![500.0, 1000.0])) as _,
            ],
        )
        .unwrap();

        let partial_a = partial_agg_batch(&batch_a, &group_columns, &aggs).unwrap();
        let partial_b = partial_agg_batch(&batch_b, &group_columns, &aggs).unwrap();

        let dir = tempfile::tempdir().unwrap();
        let path_a = dir.path().join("partial_a.parquet");
        let path_b = dir.path().join("partial_b.parquet");
        elephant_common::write_parquet_batches(&path_a, &partial_a.schema(), &[partial_a.clone()]).unwrap();
        elephant_common::write_parquet_batches(&path_b, &partial_b.schema(), &[partial_b]).unwrap();

        let fs = elephant_common::FileSet::new(vec![path_a, path_b]);
        let merged = merge_partial_fileset(&fs, &group_columns, &aggs).unwrap();

        let avg_idx = merged.schema().index_of("avg_price").unwrap();
        let customers: Vec<&str> = merged
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .iter()
            .map(|v| v.unwrap())
            .collect();
        let avgs = merged
            .column(avg_idx)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();

        let beijing = customers.iter().position(|c| *c == "北京客户").unwrap();
        assert!(
            (avgs.value(beijing) - 300.0).abs() < 1e-9,
            "expected 300.0 got {}",
            avgs.value(beijing)
        );

        let shanghai = customers.iter().position(|c| *c == "上海客户").unwrap();
        assert!((avgs.value(shanghai) - 1000.0).abs() < 1e-9);

        assert!(partial_a.schema().index_of(&mean_count_column("avg_price")).is_ok());
    }
}
