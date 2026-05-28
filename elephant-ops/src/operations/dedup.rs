//! dedup — 去重 + shard 透传。

use std::collections::HashSet;
use arrow::array::UInt64Array;
use elephant_common::error::PipelineError;
use elephant_common::FileSet;
use elephant_config::config::Step;
use elephant_context::{Context, Dataset};
use crate::operations::common::{get_batches, resolve_alias};
use crate::operations::Operation;

pub struct DedupOp;
impl Operation for DedupOp {
    fn name(&self) -> &'static str { "dedup" }
    fn execute(&self, step: &Step, ctx: &mut Context) -> Result<(), PipelineError> {
        let alias = resolve_alias(step, "deduped");
        let subset = step.subset.clone();
        let input_name = step.input.as_deref().unwrap_or("");
        let result: Vec<_> = if let Some(fs) = ctx.get_file_set(input_name) {
            fs.par_process(move |b| dedup_one(b, &subset))?
        } else {
            let input = ctx.resolve_input(step.input.as_deref())?;
            get_batches(input).iter().map(|b| dedup_one(b, &subset)).collect::<Result<Vec<arrow::record_batch::RecordBatch>, PipelineError>>()?
        };
        ctx.store(alias.clone(), Dataset::Batches(result.clone()));
        if !result.is_empty() && ctx.get_file_set(input_name).is_some() {
            let sz = ctx.runtime_config().shard_size_mb.map(|mb| mb*1024/64).unwrap_or(16000);
            let t = ctx.step_temp_dir("dedup");
            let fs = FileSet::write_shards(&result, sz, &t, "dedup")?;
            ctx.store_file_set(alias, fs);
        }
        Ok(())
    }
}
fn dedup_one(b: &arrow::record_batch::RecordBatch, subset: &Option<Vec<String>>) -> Result<arrow::record_batch::RecordBatch, PipelineError> {
    let mut seen: HashSet<Vec<u8>> = HashSet::new();
    let mut keep = Vec::new();
    for row in 0..b.num_rows() {
        let key: Vec<u8> = if let Some(cols) = subset {
            cols.iter().flat_map(|c| {
                if let Ok(idx) = b.schema().index_of(c) {
                    let mut k = c.as_bytes().to_vec(); k.push(b':');
                    k.extend(format!("{:?}", b.column(idx)).as_bytes()); k
                } else { Vec::new() }
            }).collect()
        } else { format!("row_{}", row).as_bytes().to_vec() };
        if seen.insert(key) { keep.push(row as u64); }
    }
    let idx = UInt64Array::from(keep);
    let mut nc = Vec::new();
    for i in 0..b.num_columns() { nc.push(arrow::compute::take(b.column(i).as_ref(), &idx, None).map_err(|e| PipelineError::Arrow(e))?); }
    Ok(arrow::record_batch::RecordBatch::try_new(b.schema(), nc)?)
}
