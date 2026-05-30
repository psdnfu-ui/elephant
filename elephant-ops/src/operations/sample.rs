//! sample — 取样。

use rand::Rng;
use elephant_common::error::PipelineError;
use elephant_config::config::Step;
use elephant_context::ExecutionContext;
use crate::operations::common::resolve_alias;
use crate::shard::shard_process;
use crate::operations::Operation;

#[derive(Default)]
pub struct SampleOp;
impl Operation for SampleOp {
    fn name(&self) -> &'static str { "sample" }
    fn execute(&self, step: &Step, ctx: &mut dyn ExecutionContext) -> Result<(), PipelineError> {
        let alias = resolve_alias(step, "sampled");
        let n = step.n; let frac = step.fraction;
        shard_process(step, ctx, &alias, move |b| sample_one(b, n, frac), "sample")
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
    for i in 0..b.num_columns() { nc.push(arrow::compute::take(b.column(i).as_ref(), &idx, None).map_err(PipelineError::Arrow)?); }
    Ok(arrow::record_batch::RecordBatch::try_new(b.schema(), nc)?)
}
