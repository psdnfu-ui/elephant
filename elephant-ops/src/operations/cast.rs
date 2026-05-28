//! cast — 类型转换（shard par_iter）。

use std::sync::Arc;
use arrow::compute::cast;

use elephant_common::error::PipelineError;
use elephant_common::types::str_to_dtype;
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
        let cols: Vec<(String, String)> = columns.iter().map(|(k, v)| (k.clone(), v.clone())).collect();

        let result = if let Some(ref fs) = ctx.files() {
            fs.par_process(move |batch| {
                cast_batch(batch, &cols)
            })?
        } else {
            let input = ctx.resolve_input(step.input.as_deref())?;
            get_batches(input).iter().map(|b| cast_batch(b, &cols)).collect::<Result<Vec<_>, _>>()?
        };

        ctx.store(alias, Dataset::Batches(result));
        Ok(())
    }
}

fn cast_batch(batch: &arrow::record_batch::RecordBatch, columns: &[(String, String)]) -> Result<arrow::record_batch::RecordBatch, PipelineError> {
    let mut new_cols: Vec<Arc<dyn arrow::array::Array>> = Vec::new();
    let mut new_fields = Vec::new();
    for i in 0..batch.num_columns() {
        let field = batch.schema().field(i);
        let col = batch.column(i);
        if let Some(target_type) = columns.iter().find(|(k, _)| k == field.name()).map(|(_, v)| v) {
            if let Some(target_dtype) = str_to_dtype(target_type) {
                let casted = cast(col.as_ref(), &target_dtype)?;
                new_cols.push(casted);
                new_fields.push(arrow::datatypes::Field::new(field.name(), target_dtype, true));
            } else {
                return Err(PipelineError::Type(format!("未知类型: {}", target_type)));
            }
        } else {
            new_cols.push(col.clone());
            new_fields.push(field.clone());
        }
    }
    Ok(arrow::record_batch::RecordBatch::try_new(Arc::new(arrow::datatypes::Schema::new(new_fields)), new_cols)?)
}
