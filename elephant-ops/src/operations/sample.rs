//! sample — 取样 + shard 透传。

use rand::Rng;
use elephant_common::error::PipelineError;
use elephant_common::FileSet;
use elephant_config::config::Step;
use elephant_context::{Context, Dataset};
use crate::operations::common::{get_batches, resolve_alias};
use crate::operations::Operation;

pub struct SampleOp;
impl Operation for SampleOp {
    fn name(&self) -> &'static str { "sample" }
    fn execute(&self, step: &Step, ctx: &mut Context) -> Result<(), PipelineError> {
        let alias = resolve_alias(step, "sampled");
        let n = step.n; let frac = step.fraction;
        let input_name = step.input.as_deref().unwrap_or("");
        let result: Vec<_> = if let Some(fs) = ctx.get_file_set(input_name) {
            fs.par_process(move |b| sample_one(b, n, frac))?
        } else {
            let input = ctx.resolve_input(step.input.as_deref())?;
            get_batches(input).iter().map(|b| sample_one(b, n, frac)).collect::<Result<Vec<arrow::record_batch::RecordBatch>, PipelineError>>()?
        };
        ctx.store(alias.clone(), Dataset::Batches(result.clone()));
        if !result.is_empty() && ctx.get_file_set(input_name).is_some() {
            let sz = ctx.runtime_config().shard_size_mb.map(|mb| mb*1024/64).unwrap_or(16000);
            let t = ctx.step_temp_dir("sample");
            let fs = FileSet::write_shards(&result, sz, &t, "sample")?;
            ctx.store_file_set(alias, fs);
        }
        Ok(())
    }
}
fn sample_one(b: &arrow::record_batch::RecordBatch, n: Option<usize>, frac: Option<f64>) -> Result<arrow::record_batch::RecordBatch, PipelineError> {
    let total = b.num_rows();
    let count = if let Some(n) = n { n.min(total) } else if let Some(f) = frac { (total as f64 * f) as usize } else { total };
    let mut rng = rand::thread_rng();
    let mut indices: Vec<usize> = (0..total).collect();
    for i in (1..total).rev() { indices.swap(i, rng.gen_range(0..=i)); }
    indices.truncate(count); indices.sort();
    let idx = arrow::array::UInt64Array::from(indices.iter().map(|&i| i as u64).collect::<Vec<_>>());
    let mut nc = Vec::new();
    for i in 0..b.num_columns() { nc.push(arrow::compute::take(b.column(i).as_ref(), &idx, None).map_err(|e| PipelineError::Arrow(e))?); }
    Ok(arrow::record_batch::RecordBatch::try_new(b.schema(), nc)?)
}
