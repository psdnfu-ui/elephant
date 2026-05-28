//! dedup — 按列去重（shard par_iter）。

use std::collections::HashSet;
use arrow::array::UInt64Array;

use elephant_common::error::PipelineError;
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

        let result = if let Some(ref fs) = ctx.files() {
            let sub = subset.clone();
            fs.par_process(move |batch| {
                dedup_batch(batch, &sub)
            })?
        } else {
            let input = ctx.resolve_input(step.input.as_deref())?;
            get_batches(input).iter().map(|b| dedup_batch(b, &subset)).collect::<Result<Vec<_>, _>>()?
        };

        ctx.store(alias, Dataset::Batches(result));
        Ok(())
    }
}

fn dedup_batch(batch: &arrow::record_batch::RecordBatch, subset: &Option<Vec<String>>) -> Result<arrow::record_batch::RecordBatch, PipelineError> {
    let mut seen: HashSet<Vec<u8>> = HashSet::new();
    let n = batch.num_rows();
    let mut keep: Vec<u64> = Vec::new();
    for row in 0..n {
        let key: Vec<u8> = if let Some(cols) = subset {
            cols.iter().flat_map(|c| {
                if let Ok(idx) = batch.schema().index_of(c) {
                    let mut b = c.as_bytes().to_vec();
                    b.push(b':');
                    b.extend(format!("{:?}", batch.column(idx)).as_bytes());
                    b
                } else { Vec::new() }
            }).collect()
        } else {
            format!("row_{}", row).as_bytes().to_vec()
        };
        if seen.insert(key) { keep.push(row as u64); }
    }
    let idx_arr = UInt64Array::from(keep);
    let mut new_cols = Vec::new();
    for i in 0..batch.num_columns() {
        new_cols.push(arrow::compute::take(batch.column(i).as_ref(), &idx_arr, None).map_err(|e| PipelineError::Arrow(e))?);
    }
    Ok(arrow::record_batch::RecordBatch::try_new(batch.schema(), new_cols)?)
}
