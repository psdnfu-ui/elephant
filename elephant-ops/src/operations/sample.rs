//! sample — 随机取样（shard par_iter）。

use rand::Rng;

use elephant_common::error::PipelineError;
use elephant_config::config::Step;
use elephant_context::{Context, Dataset};

use crate::operations::common::{get_batches, resolve_alias};
use crate::operations::Operation;

pub struct SampleOp;

impl Operation for SampleOp {
    fn name(&self) -> &'static str { "sample" }

    fn execute(&self, step: &Step, ctx: &mut Context) -> Result<(), PipelineError> {
        let alias = resolve_alias(step, "sampled");
        let sample_n = step.n;
        let sample_frac = step.fraction;

        let result = if let Some(ref fs) = ctx.files() {
            fs.par_process(move |batch| {
                sample_batch(batch, sample_n, sample_frac)
            })?
        } else {
            let input = ctx.resolve_input(step.input.as_deref())?;
            get_batches(input).iter().map(|b| sample_batch(b, sample_n, sample_frac)).collect::<Result<Vec<_>, _>>()?
        };

        ctx.store(alias, Dataset::Batches(result));
        Ok(())
    }
}

fn sample_batch(batch: &arrow::record_batch::RecordBatch, n: Option<usize>, frac: Option<f64>) -> Result<arrow::record_batch::RecordBatch, PipelineError> {
    let total = batch.num_rows();
    let count = if let Some(n) = n { n.min(total) } else if let Some(f) = frac { (total as f64 * f) as usize } else { total };
    let mut rng = rand::thread_rng();
    let mut indices: Vec<usize> = (0..total).collect();
    for i in (1..total).rev() { indices.swap(i, rng.gen_range(0..=i)); }
    indices.truncate(count);
    indices.sort();
    let idx_arr = arrow::array::UInt64Array::from(indices.iter().map(|&i| i as u64).collect::<Vec<_>>());
    let mut new_cols = Vec::new();
    for i in 0..batch.num_columns() {
        new_cols.push(arrow::compute::take(batch.column(i).as_ref(), &idx_arr, None).map_err(|e| PipelineError::Arrow(e))?);
    }
    Ok(arrow::record_batch::RecordBatch::try_new(batch.schema(), new_cols)?)
}
