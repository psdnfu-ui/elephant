//! 路由引擎：hash → 分组 → Arrow take → 发送到分片队列。

use std::collections::hash_map::DefaultHasher;
use std::collections::HashMap;
use std::hash::Hasher;
use std::sync::Arc;

use arrow::array::{ArrayRef, UInt64Array};
use arrow::datatypes::{Field, Schema};
use arrow::record_batch::RecordBatch;

use elephant_common::error::PipelineError;
use elephant_common::hash_array_value;

/// 给 RecordBatch 添加 `_source_file` 列（标记来源文件）。
pub(crate) fn add_source_col(batch: &RecordBatch, filename: &str) -> RecordBatch {
    use arrow::array::StringArray;

    let n = batch.num_rows();
    let src_arr: ArrayRef = Arc::new(StringArray::from(vec![filename; n]));
    let src_field = Field::new("_source_file", arrow::datatypes::DataType::Utf8, true);

    let mut new_fields: Vec<_> = batch.schema().fields().iter().map(|f| f.as_ref().clone()).collect();
    let mut new_cols: Vec<ArrayRef> = batch.columns().to_vec();

    if let Some(idx) = new_fields.iter().position(|f| f.name() == "_source_file") {
        new_fields[idx] = src_field;
        new_cols[idx] = src_arr;
    } else {
        new_fields.push(src_field);
        new_cols.push(src_arr);
    }

    RecordBatch::try_new(Arc::new(Schema::new(new_fields)), new_cols)
        .unwrap_or_else(|_| batch.clone())
}

/// 批量路由：计算每行 hash → 按分片分组 → Arrow take 提取子集 → 发送到对应 channel。
pub(crate) fn route_batch(
    batch: &RecordBatch,
    shard_by: Option<&[String]>,
    n_shards: usize,
    txs: &[crossbeam_channel::Sender<RecordBatch>],
) -> Result<(), PipelineError> {
    let num_rows = batch.num_rows();
    if num_rows == 0 { return Ok(()); }

    let shard_ids = compute_shard_ids(batch, shard_by, n_shards);

    let mut groups: HashMap<usize, Vec<usize>> = HashMap::new();
    for (row, &sid) in shard_ids.iter().enumerate() {
        groups.entry(sid).or_default().push(row);
    }

    let schema = batch.schema();
    for (&shard_id, rows) in groups.iter() {
        let idx_arr = UInt64Array::from(rows.iter().map(|&r| r as u64).collect::<Vec<_>>());
        let mut cols = Vec::with_capacity(batch.num_columns());
        for c in 0..batch.num_columns() {
            cols.push(
                arrow::compute::take(batch.column(c).as_ref(), &idx_arr, None)
                    .map_err(PipelineError::Arrow)?
            );
        }
        let sub_batch = RecordBatch::try_new(schema.clone(), cols)?;

        txs[shard_id]
            .send(sub_batch)
            .map_err(|_| PipelineError::Operation(
                format!("collect: shard {} channel closed unexpectedly", shard_id)
            ))?;
    }
    Ok(())
}

fn compute_shard_ids(
    batch: &RecordBatch,
    shard_by: Option<&[String]>,
    n_shards: usize,
) -> Vec<usize> {
    let num_rows = batch.num_rows();
    let mut ids = Vec::with_capacity(num_rows);
    let schema = batch.schema();

    if let Some(cols) = shard_by {
        let col_indices: Vec<usize> = cols.iter()
            .filter_map(|col| schema.index_of(col).ok())
            .collect();

        for row in 0..num_rows {
            let mut hasher = DefaultHasher::new();
            for &ci in &col_indices {
                hash_array_value(batch.column(ci).as_ref(), row, &mut hasher);
            }
            ids.push((hasher.finish() % (n_shards as u64)) as usize);
        }
    } else {
        let num_cols = batch.num_columns();
        for row in 0..num_rows {
            let mut hasher = DefaultHasher::new();
            for c in 0..num_cols {
                hash_array_value(batch.column(c).as_ref(), row, &mut hasher);
            }
            ids.push((hasher.finish() % (n_shards as u64)) as usize);
        }
    }
    ids
}
