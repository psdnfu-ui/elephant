//! cast — 类型转换。

use std::sync::Arc;
use arrow::compute::cast;
use elephant_common::error::PipelineError;
use elephant_common::types::str_to_dtype;
use elephant_config::config::Step;
use elephant_context::ExecutionContext;
use crate::operations::common::resolve_alias;
use crate::shard::shard_process;
use crate::operations::Operation;

#[derive(Default)]
pub struct CastOp;
impl Operation for CastOp {
    fn name(&self) -> &'static str { "cast" }
    fn execute(&self, step: &Step, ctx: &mut dyn ExecutionContext) -> Result<(), PipelineError> {
        let alias = resolve_alias(step, "cast");
        let cols = step.columns.clone().ok_or_else(|| PipelineError::Config("cast: columns 缺失".into()))?;
        let col_list: Vec<(String, String)> = cols.iter().map(|(k,v)| (k.clone(), v.clone())).collect();
        shard_process(step, ctx, &alias, move |b| cast_one(b, &col_list), "cast")
    }
}
fn cast_one(b: &arrow::record_batch::RecordBatch, cols: &[(String, String)]) -> Result<arrow::record_batch::RecordBatch, PipelineError> {
    let mut nc: Vec<Arc<dyn arrow::array::Array>> = Vec::new();
    let mut nf = Vec::new();
    for i in 0..b.num_columns() {
        let field = b.schema().field(i).clone();
        let col = b.column(i);
        if let Some(target) = cols.iter().find(|(k,_)| k==field.name()).map(|(_,v)| v) {
            if let Some(dt) = str_to_dtype(target) { nc.push(cast(col.as_ref(), &dt)?); nf.push(arrow::datatypes::Field::new(field.name(), dt, true)); }
            else { return Err(PipelineError::Type(format!("未知类型: {}", target))); }
        } else { nc.push(col.clone()); nf.push(field.clone()); }
    }
    Ok(arrow::record_batch::RecordBatch::try_new(Arc::new(arrow::datatypes::Schema::new(nf)), nc)?)
}
