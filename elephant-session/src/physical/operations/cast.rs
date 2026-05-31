//! cast — 类型转换。

use std::sync::Arc;

use arrow::compute::cast;
use arrow::record_batch::RecordBatch;
use elephant_common::error::PipelineError;
use elephant_common::types::str_to_dtype;
use elephant_common::config::Step;
use crate::runtime::ExecutionContext;

use crate::physical::operations::common::{resolve_alias, store_shard_map_output};
use crate::physical::operations::Operation;
use crate::physical::shard::{shard_map, MapConfig};

#[derive(Default)]
pub struct CastOp;

impl Operation for CastOp {
    fn name(&self) -> &'static str {
        "cast"
    }

    fn execute(&self, step: &Step, ctx: &mut dyn ExecutionContext) -> Result<(), PipelineError> {
        let alias = resolve_alias(step, "cast");
        let cols = step
            .columns
            .clone()
            .ok_or_else(|| PipelineError::Config("cast: columns 缺失".into()))?;
        let col_list: Vec<(String, String)> = cols.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
        let input_name = step.input.as_deref().unwrap_or("");
        let prefix = format!("cast_{alias}");
        let out_fs = shard_map(
            step,
            ctx,
            input_name,
            "cast",
            &prefix,
            MapConfig::preserve_layout(),
            move |batch| cast_one(&batch, &col_list),
        )?;
        store_shard_map_output(ctx, &alias, out_fs)
    }
}

fn cast_one(b: &RecordBatch, cols: &[(String, String)]) -> Result<RecordBatch, PipelineError> {
    let mut nc: Vec<Arc<dyn arrow::array::Array>> = Vec::new();
    let mut nf = Vec::new();
    for i in 0..b.num_columns() {
        let field = b.schema().field(i).clone();
        let col = b.column(i);
        if let Some(target) = cols
            .iter()
            .find(|(k, _)| k == field.name())
            .map(|(_, v)| v)
        {
            if let Some(dt) = str_to_dtype(target) {
                nc.push(cast(col.as_ref(), &dt).map_err(PipelineError::Arrow)?);
                nf.push(arrow::datatypes::Field::new(field.name(), dt, true));
            } else {
                return Err(PipelineError::Type(format!("未知类型: {target}")));
            }
        } else {
            nc.push(col.clone());
            nf.push(field);
        }
    }
    Ok(RecordBatch::try_new(
        Arc::new(arrow::datatypes::Schema::new(nf)),
        nc,
    )?)
}
