//! join 核心：hash map + batch 级 inner/left join。

use std::collections::HashMap;
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, BooleanArray, Float64Array, Int64Array, StringArray};
use arrow::datatypes::Field;
use arrow::record_batch::RecordBatch;
use elephant_common::error::PipelineError;

pub fn flatten_batches(batches: &[RecordBatch]) -> Result<RecordBatch, PipelineError> {
    if batches.is_empty() {
        return Err(PipelineError::Operation("join: 数据为空".into()));
    }
    if batches.len() == 1 {
        return Ok(batches[0].clone());
    }
    Ok(arrow::compute::concat_batches(&batches[0].schema(), batches)?)
}

pub fn build_hash_map(right: &RecordBatch, col_idx: usize) -> HashMap<String, Vec<usize>> {
    let col = right.column(col_idx);
    let mut map: HashMap<String, Vec<usize>> = HashMap::new();
    for i in 0..right.num_rows() {
        let key = array_value_to_string(col.as_ref(), i);
        map.entry(key).or_default().push(i);
    }
    map
}

pub fn batch_inner_join(
    left_chunk: &RecordBatch,
    lc: usize,
    right: &RecordBatch,
    _rc: usize,
    rmap: &HashMap<String, Vec<usize>>,
    suffix: &str,
) -> Result<RecordBatch, PipelineError> {
    let lcol = left_chunk.column(lc);
    let mut l_idx = Vec::new();
    let mut r_idx = Vec::new();
    for i in 0..left_chunk.num_rows() {
        let key = array_value_to_string(lcol.as_ref(), i);
        if let Some(rids) = rmap.get(&key) {
            for &r in rids {
                l_idx.push(i);
                r_idx.push(r);
            }
        }
    }
    build_joined(left_chunk, &l_idx, right, &r_idx, suffix)
}

pub fn batch_left_join(
    left_chunk: &RecordBatch,
    lc: usize,
    right: &RecordBatch,
    _rc: usize,
    rmap: &HashMap<String, Vec<usize>>,
    suffix: &str,
) -> Result<RecordBatch, PipelineError> {
    let lcol = left_chunk.column(lc);
    let mut l_idx = Vec::new();
    let mut r_idx: Vec<Option<usize>> = Vec::new();
    for i in 0..left_chunk.num_rows() {
        let key = array_value_to_string(lcol.as_ref(), i);
        if let Some(rids) = rmap.get(&key) {
            for &r in rids {
                l_idx.push(i);
                r_idx.push(Some(r));
            }
        } else {
            l_idx.push(i);
            r_idx.push(None);
        }
    }
    build_joined_opt(left_chunk, &l_idx, right, &r_idx, suffix)
}

pub fn join_batch(
    left: &RecordBatch,
    lc: usize,
    right: &RecordBatch,
    rc: usize,
    rmap: &HashMap<String, Vec<usize>>,
    how: &str,
    suffix: &str,
) -> Result<RecordBatch, PipelineError> {
    if left.num_rows() == 0 {
        return Ok(left.clone());
    }
    match how {
        "left" => batch_left_join(left, lc, right, rc, rmap, suffix),
        "outer" | "cross" => Err(PipelineError::Config(format!(
            "join: how='{how}' 尚未支持"
        ))),
        _ => batch_inner_join(left, lc, right, rc, rmap, suffix),
    }
}

fn build_joined(
    left: &RecordBatch,
    l_idx: &[usize],
    right: &RecordBatch,
    r_idx: &[usize],
    suffix: &str,
) -> Result<RecordBatch, PipelineError> {
    let mut cols: Vec<ArrayRef> = Vec::new();
    let mut fields: Vec<Field> = Vec::new();
    let l_schema = left.schema();
    let r_schema = right.schema();
    for i in 0..left.num_columns() {
        fields.push(l_schema.field(i).clone());
        cols.push(take_by_idx(left.column(i).as_ref(), l_idx));
    }
    for i in 0..right.num_columns() {
        let f = r_schema.field(i);
        let name = if l_schema.index_of(f.name()).is_ok() {
            format!("{}{}", f.name(), suffix)
        } else {
            f.name().to_string()
        };
        fields.push(Field::new(&name, f.data_type().clone(), f.is_nullable()));
        cols.push(take_by_idx(right.column(i).as_ref(), r_idx));
    }
    Ok(RecordBatch::try_new(
        Arc::new(arrow::datatypes::Schema::new(fields)),
        cols,
    )?)
}

fn build_joined_opt(
    left: &RecordBatch,
    l_idx: &[usize],
    right: &RecordBatch,
    r_idx: &[Option<usize>],
    suffix: &str,
) -> Result<RecordBatch, PipelineError> {
    let mut cols: Vec<ArrayRef> = Vec::new();
    let mut fields: Vec<Field> = Vec::new();
    let l_schema = left.schema();
    let r_schema = right.schema();
    for i in 0..left.num_columns() {
        fields.push(l_schema.field(i).clone());
        cols.push(take_by_idx(left.column(i).as_ref(), l_idx));
    }
    for i in 0..right.num_columns() {
        let f = r_schema.field(i);
        let name = if l_schema.index_of(f.name()).is_ok() {
            format!("{}{}", f.name(), suffix)
        } else {
            f.name().to_string()
        };
        fields.push(Field::new(&name, f.data_type().clone(), f.is_nullable()));
        cols.push(take_by_idx_opt(right.column(i).as_ref(), r_idx)?);
    }
    Ok(RecordBatch::try_new(
        Arc::new(arrow::datatypes::Schema::new(fields)),
        cols,
    )?)
}

fn take_by_idx(arr: &dyn Array, idx: &[usize]) -> ArrayRef {
    let i = arrow::array::UInt64Array::from(idx.iter().map(|&n| n as u64).collect::<Vec<_>>());
    arrow::compute::take(arr, &i, None).unwrap()
}

fn take_by_idx_opt(arr: &dyn Array, idx: &[Option<usize>]) -> Result<ArrayRef, PipelineError> {
    if let Some(a) = arr.as_any().downcast_ref::<Int64Array>() {
        Ok(Arc::new(Int64Array::from(
            idx.iter().map(|&i| i.map(|r| a.value(r))).collect::<Vec<_>>(),
        )))
    } else if let Some(a) = arr.as_any().downcast_ref::<Float64Array>() {
        Ok(Arc::new(Float64Array::from(
            idx.iter().map(|&i| i.map(|r| a.value(r))).collect::<Vec<_>>(),
        )))
    } else if let Some(a) = arr.as_any().downcast_ref::<StringArray>() {
        Ok(Arc::new(StringArray::from(
            idx.iter()
                .map(|&i| i.map(|r| a.value(r).to_string()))
                .collect::<Vec<_>>(),
        )))
    } else {
        let vals: Vec<bool> = idx.iter().map(|&opt| opt.is_some()).collect();
        Ok(Arc::new(BooleanArray::from(vals)))
    }
}

pub fn array_value_to_string(arr: &dyn Array, idx: usize) -> String {
    if let Some(a) = arr.as_any().downcast_ref::<Int64Array>() {
        a.value(idx).to_string()
    } else if let Some(a) = arr.as_any().downcast_ref::<Float64Array>() {
        a.value(idx).to_string()
    } else if let Some(a) = arr.as_any().downcast_ref::<StringArray>() {
        a.value(idx).to_string()
    } else if let Some(a) = arr.as_any().downcast_ref::<BooleanArray>() {
        a.value(idx).to_string()
    } else {
        format!("{:?}", arr)
    }
}
