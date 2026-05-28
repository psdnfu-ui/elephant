//! cast — 类型转换 + shard 透传。

use std::sync::Arc;
use arrow::compute::cast;
use elephant_common::error::PipelineError;
use elephant_common::types::str_to_dtype;
use elephant_common::FileSet;
use elephant_config::config::Step;
use elephant_context::{Context, Dataset};
use crate::operations::common::{get_batches, resolve_alias};
use crate::operations::Operation;

pub struct CastOp;
impl Operation for CastOp {
    fn name(&self) -> &'static str { "cast" }
    fn execute(&self, step: &Step, ctx: &mut Context) -> Result<(), PipelineError> {
        let alias = resolve_alias(step, "cast");
        let columns = step.columns.as_ref().ok_or_else(|| PipelineError::Config("cast: columns 缺失".into()))?;
        let cols: Vec<(String, String)> = columns.iter().map(|(k,v)| (k.clone(), v.clone())).collect();
        let input_name = step.input.as_deref().unwrap_or("");
        let result: Vec<_> = if let Some(fs) = ctx.get_file_set(input_name) {
            fs.par_process(move |b| cast_one(b, &cols))?
        } else {
            let input = ctx.resolve_input(step.input.as_deref())?;
            get_batches(input).iter().map(|b| cast_one(b, &cols)).collect::<Result<Vec<arrow::record_batch::RecordBatch>, PipelineError>>()?
        };
        ctx.store(alias.clone(), Dataset::Batches(result.clone()));
        if !result.is_empty() && ctx.get_file_set(input_name).is_some() {
            let sz = ctx.runtime_config().shard_size_mb.map(|mb| mb*1024/64).unwrap_or(16000);
            let t = ctx.step_temp_dir("cast");
            let fs = FileSet::write_shards(&result, sz, &t, "cast")?;
            ctx.store_file_set(alias, fs);
        }
        Ok(())
    }
}
fn cast_one(b: &arrow::record_batch::RecordBatch, cols: &[(String, String)]) -> Result<arrow::record_batch::RecordBatch, PipelineError> {
    let mut nc: Vec<Arc<dyn arrow::array::Array>> = Vec::new();
    let mut nf = Vec::new();
    for i in 0..b.num_columns() {
        let field = b.schema().field(i).clone();
        let col = b.column(i);
        if let Some(target) = cols.iter().find(|(k,_)| k==field.name()).map(|(_,v)| v) {
            if let Some(dt) = str_to_dtype(target) {
                nc.push(cast(col.as_ref(), &dt)?);
                nf.push(arrow::datatypes::Field::new(field.name(), dt, true));
            } else { return Err(PipelineError::Type(format!("未知类型: {}", target))); }
        } else { nc.push(col.clone()); nf.push(field.clone()); }
    }
    Ok(arrow::record_batch::RecordBatch::try_new(Arc::new(arrow::datatypes::Schema::new(nf)), nc)?)
}
