//! join — 表连接 + re-shard 对齐 + 内部并行处理。

use std::collections::HashMap;
use std::sync::Arc;
use arrow::array::{Array, ArrayRef, Int64Array, StringArray, Float64Array, BooleanArray};
use arrow::datatypes::Field;
use arrow::record_batch::RecordBatch;
use rayon::prelude::*;
use elephant_common::error::PipelineError;
use elephant_common::FileSet;
use elephant_config::config::Step;
use elephant_context::{Dataset, ExecutionContext};
use crate::operations::common::{get_batches, resolve_alias, shard_bytes, shard_rows};
use crate::operations::Operation;

#[derive(Default)]
pub struct JoinOp;
impl Operation for JoinOp {
    fn name(&self) -> &'static str { "join" }
    fn execute(&self, step: &Step, ctx: &mut dyn ExecutionContext) -> Result<(), PipelineError> {
        let alias = resolve_alias(step, "joined");
        let how = step.how.as_deref().unwrap_or("inner");
        let join_col = step.on.as_ref().and_then(|v| v.first())
            .ok_or_else(|| PipelineError::Config("join: on 列缺失".into()))?;
        let suffix = step.suffix.as_deref().unwrap_or("_right");
        let left_name = step.input.as_deref().unwrap_or("");

        let left_batches = read_side(left_name, ctx)?;
        let right_name = resolve_right_name(step);
        let right_batches = if !right_name.is_empty() { read_side(right_name, ctx)? } else { vec![] };

        if left_batches.is_empty() || right_batches.is_empty() {
            ctx.store(alias, Dataset::empty());
            return Ok(());
        }

        // Re-shard 对齐：取大的一方计算 shard_size
        let _left_rows: usize = left_batches.iter().map(|b| b.num_rows()).sum();
        let _right_rows: usize = right_batches.iter().map(|b| b.num_rows()).sum();
        let shard_size = shard_rows(ctx);
        let max_bytes = shard_bytes(ctx);

        let temp = ctx.step_temp_dir("join");
        let left_dir = temp.join("left");
        let right_dir = temp.join("right");
        FileSet::write_shards_sized(&left_batches, shard_size, max_bytes, &left_dir, "left", 0)?;
        FileSet::write_shards_sized(&right_batches, shard_size, max_bytes, &right_dir, "right", 0)?;

        // 展平左右表
        let left_flat = flatten(&left_batches)?;
        let right_flat = flatten(&right_batches)?;

        let lc = left_flat.schema().index_of(join_col)
            .map_err(|_| PipelineError::Config(format!("左表列 '{}' 不存在", join_col)))?;
        let rc = right_flat.schema().index_of(join_col)
            .map_err(|_| PipelineError::Config(format!("右表列 '{}' 不存在", join_col)))?;

        // 构建右表 hash map
        let rmap = build_hash_map(&right_flat, rc);

        // 并行 join：对左表行分片并行处理
        let left_n = left_flat.num_rows();
        let num_threads = ctx.runtime_config().n_threads.unwrap_or(4);
        let chunk_size = left_n.div_ceil(num_threads).max(1);
        let rmap = Arc::new(rmap);
        let suffix = suffix.to_string();

        let chunks: Vec<RecordBatch> = (0..left_n).step_by(chunk_size)
            .collect::<Vec<_>>()
            .par_iter()
            .map(|&start| {
                let end = (start + chunk_size).min(left_n);
                let slice = left_flat.slice(start, end - start);
                match how {
                    "left" => par_left_join(&slice, lc, &right_flat, rc, &rmap, &suffix),
                    _ => par_inner_join(&slice, lc, &right_flat, rc, &rmap, &suffix),
                }
            })
            .collect::<Result<Vec<_>, _>>()?;

        let result = flatten(&chunks)?;

        // re-shard 输出
        let out_dir = temp.join("out");
        let fs = FileSet::write_shards_sized(std::slice::from_ref(&result), shard_size, max_bytes, &out_dir, "join_out", 0)?;

        ctx.store(alias.clone(), Dataset::Batches(vec![result]));
        if !fs.is_empty() { ctx.store_file_set(alias.clone(), fs); }
        Ok(())
    }
}

fn read_side(name: &str, ctx: &dyn ExecutionContext) -> Result<Vec<RecordBatch>, PipelineError> {
    if let Some(fs) = ctx.get_file_set(name) {
        Ok(fs.read_all()?)
    } else if let Ok(ds) = ctx.get(name) {
        Ok(get_batches(ds).to_vec())
    } else { Ok(vec![]) }
}

fn resolve_right_name(step: &Step) -> &str {
    if let Some(ref r) = step.right {
        match r { elephant_config::config::SourceOrRef::Ref { dataset } => dataset.as_str(), _ => "" }
    } else if let Some(ref inputs) = step.inputs {
        inputs.first().map(|s| s.as_str()).unwrap_or("")
    } else { "" }
}

fn flatten(batches: &[RecordBatch]) -> Result<RecordBatch, PipelineError> {
    if batches.len() == 1 { return Ok(batches[0].clone()); }
    if batches.is_empty() { return Err(PipelineError::Operation("join: 数据为空".into())); }
    Ok(arrow::compute::concat_batches(&batches[0].schema(), batches)?)
}

fn build_hash_map(right: &RecordBatch, col_idx: usize) -> HashMap<String, Vec<usize>> {
    let col = right.column(col_idx);
    let mut map: HashMap<String, Vec<usize>> = HashMap::new();
    for i in 0..right.num_rows() {
        let key = array_value_to_string(col.as_ref(), i);
        map.entry(key).or_default().push(i);
    }
    map
}

fn par_inner_join(left_chunk: &RecordBatch, lc: usize, right: &RecordBatch, _rc: usize,
                  rmap: &HashMap<String, Vec<usize>>, suffix: &str) -> Result<RecordBatch, PipelineError> {
    let lcol = left_chunk.column(lc);
    let mut l_idx = Vec::new();
    let mut r_idx = Vec::new();
    for i in 0..left_chunk.num_rows() {
        let key = array_value_to_string(lcol.as_ref(), i);
        if let Some(rids) = rmap.get(&key) {
            for &r in rids { l_idx.push(i); r_idx.push(r); }
        }
    }
    build_joined(left_chunk, &l_idx, right, &r_idx, suffix)
}

fn par_left_join(left_chunk: &RecordBatch, lc: usize, right: &RecordBatch, _rc: usize,
                 rmap: &HashMap<String, Vec<usize>>, suffix: &str) -> Result<RecordBatch, PipelineError> {
    let lcol = left_chunk.column(lc);
    let mut l_idx = Vec::new();
    let mut r_idx: Vec<Option<usize>> = Vec::new();
    for i in 0..left_chunk.num_rows() {
        let key = array_value_to_string(lcol.as_ref(), i);
        if let Some(rids) = rmap.get(&key) {
            for &r in rids { l_idx.push(i); r_idx.push(Some(r)); }
        } else {
            l_idx.push(i); r_idx.push(None);
        }
    }
    build_joined_opt(left_chunk, &l_idx, right, &r_idx, suffix)
}

fn build_joined(left: &RecordBatch, l_idx: &[usize], right: &RecordBatch, r_idx: &[usize],
                suffix: &str) -> Result<RecordBatch, PipelineError> {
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
        let name = if l_schema.index_of(f.name()).is_ok() { format!("{}{}", f.name(), suffix) } else { f.name().to_string() };
        fields.push(Field::new(&name, f.data_type().clone(), f.is_nullable()));
        cols.push(take_by_idx(right.column(i).as_ref(), r_idx));
    }
    Ok(RecordBatch::try_new(Arc::new(arrow::datatypes::Schema::new(fields)), cols)?)
}

fn build_joined_opt(left: &RecordBatch, l_idx: &[usize], right: &RecordBatch,
                    r_idx: &[Option<usize>], suffix: &str) -> Result<RecordBatch, PipelineError> {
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
        let name = if l_schema.index_of(f.name()).is_ok() { format!("{}{}", f.name(), suffix) } else { f.name().to_string() };
        fields.push(Field::new(&name, f.data_type().clone(), f.is_nullable()));
        cols.push(take_by_idx_opt(right.column(i).as_ref(), r_idx)?);
    }
    Ok(RecordBatch::try_new(Arc::new(arrow::datatypes::Schema::new(fields)), cols)?)
}

fn take_by_idx(arr: &dyn Array, idx: &[usize]) -> ArrayRef {
    let i = arrow::array::UInt64Array::from(idx.iter().map(|&i| i as u64).collect::<Vec<_>>());
    arrow::compute::take(arr, &i, None).unwrap()
}

fn take_by_idx_opt(arr: &dyn Array, idx: &[Option<usize>]) -> Result<ArrayRef, PipelineError> {
    if let Some(a) = arr.as_any().downcast_ref::<Int64Array>() {
        Ok(Arc::new(Int64Array::from(idx.iter().map(|&i| i.map(|r| a.value(r))).collect::<Vec<_>>())))
    } else if let Some(a) = arr.as_any().downcast_ref::<Float64Array>() {
        Ok(Arc::new(Float64Array::from(idx.iter().map(|&i| i.map(|r| a.value(r))).collect::<Vec<_>>())))
    } else if let Some(a) = arr.as_any().downcast_ref::<StringArray>() {
        Ok(Arc::new(StringArray::from(idx.iter().map(|&i| i.map(|r| a.value(r).to_string())).collect::<Vec<_>>())))
    } else {
        let vals: Vec<bool> = idx.iter().map(|&opt| opt.is_some()).collect();
        Ok(Arc::new(BooleanArray::from(vals)))
    }
}

fn array_value_to_string(arr: &dyn Array, idx: usize) -> String {
    if let Some(a) = arr.as_any().downcast_ref::<Int64Array>() { a.value(idx).to_string() }
    else if let Some(a) = arr.as_any().downcast_ref::<Float64Array>() { a.value(idx).to_string() }
    else if let Some(a) = arr.as_any().downcast_ref::<StringArray>() { a.value(idx).to_string() }
    else if let Some(a) = arr.as_any().downcast_ref::<BooleanArray>() { a.value(idx).to_string() }
    else { format!("{:?}", arr) }
}
