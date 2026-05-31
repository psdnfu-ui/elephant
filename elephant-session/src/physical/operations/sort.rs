//! sort — 排序。

use arrow::record_batch::RecordBatch;
use elephant_common::error::PipelineError;
use elephant_common::config::Step;
use crate::runtime::ExecutionContext;

use crate::physical::operations::common::{resolve_alias, resolve_shard_prefix, store_shard_map_output};
use crate::physical::operations::Operation;
use crate::physical::shard::{shard_map, MapConfig};

#[derive(Default)]
pub struct SortOp;

impl Operation for SortOp {
    fn name(&self) -> &'static str {
        "sort"
    }

    fn execute(&self, step: &Step, ctx: &mut dyn ExecutionContext) -> Result<(), PipelineError> {
        let alias = resolve_alias(step, "sorted");
        let sc = step
            .by
            .as_ref()
            .and_then(|v| v.first())
            .ok_or_else(|| PipelineError::Config("sort: by 缺失".into()))?;
        let col = sc.column.clone();
        let ord = sc.order.clone();
        let input_name = step.input.as_deref().unwrap_or("");
        let prefix = resolve_shard_prefix(ctx, &format!("sort_{alias}"));
        let mut out_fs = shard_map(
            step,
            ctx,
            input_name,
            "sort",
            &prefix,
            MapConfig::preserve_layout(),
            move |batch| sort_batch(&batch, &col, &ord),
        )?;
        if let Some(up) = ctx.get_file_set(input_name)
            && out_fs.shard_key.is_none() {
                out_fs.shard_key = up.shard_key.clone();
            }
        out_fs.sorted_output = true;
        store_shard_map_output(ctx, &alias, out_fs)
    }
}

fn sort_batch(
    b: &RecordBatch,
    col: &str,
    ord: &str,
) -> Result<RecordBatch, PipelineError> {
    let ci = b
        .schema()
        .index_of(col)
        .map_err(|_| PipelineError::Config(format!("列不存在: {col}")))?;
    let indices = arrow::compute::sort_to_indices(
        b.column(ci).as_ref(),
        Some(arrow::compute::SortOptions {
            descending: ord == "desc",
            nulls_first: false,
        }),
        None,
    )
    .map_err(PipelineError::Arrow)?;
    let mut nc = Vec::new();
    for i in 0..b.num_columns() {
        nc.push(
            arrow::compute::take(b.column(i).as_ref(), &indices, None)
                .map_err(PipelineError::Arrow)?,
        );
    }
    Ok(RecordBatch::try_new(b.schema(), nc)?)
}
