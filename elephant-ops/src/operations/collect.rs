//! collect — merge 上游分片 → 排序 → 重新分片。

use elephant_common::error::PipelineError;
use elephant_common::FileSet;
use elephant_context::{Context, Dataset};

use crate::operations::common::{get_batches, resolve_alias};
use crate::operations::Operation;

pub struct CollectOp;

impl Operation for CollectOp {
    fn name(&self) -> &'static str { "collect" }

    fn execute(&self, step: &Step, ctx: &mut Context) -> Result<(), PipelineError> {
        let alias = resolve_alias(step, "collected");

        // merge: 从 FileSet 或 Dataset 获取全部数据
        let batches = if let Some(ref fs) = ctx.files() {
            fs.read_all()?
        } else {
            let input = ctx.resolve_input(step.input.as_deref())?;
            get_batches(input).to_vec()
        };

        if batches.is_empty() {
            ctx.store(alias, Dataset::empty());
            return Ok(());
        }

        // 可选排序
        let sorted = if let Some(ref sort_cols) = step.by {
            let mut all = Vec::new();
            for batch in &batches {
                for sc in sort_cols {
                    let col_idx = batch.schema().index_of(&sc.column)
                        .map_err(|_| PipelineError::Config(format!("列不存在: {}", sc.column)))?;
                    let col = batch.column(col_idx);
                    let indices = arrow::compute::sort_to_indices(
                        col.as_ref(),
                        Some(arrow::compute::SortOptions { descending: sc.order == "desc", nulls_first: false }),
                        None,
                    ).map_err(|e| PipelineError::Arrow(e))?;
                    let mut new_cols = Vec::new();
                    for i in 0..batch.num_columns() {
                        new_cols.push(arrow::compute::take(batch.column(i).as_ref(), &indices, None).map_err(|e| PipelineError::Arrow(e))?);
                    }
                    all.push(arrow::record_batch::RecordBatch::try_new(batch.schema(), new_cols)?);
                }
            }
            all
        } else {
            batches
        };

        // 重新分片
        let shard_size = ctx.runtime_config().shard_size_mb.map(|mb| mb * 1024 * 1024 / 64).unwrap_or(100_000);
        let temp_dir = ctx.step_temp_dir("collect");
        let fs = FileSet::write_shards(&sorted, shard_size, &temp_dir, "collect")?;

        ctx.store(alias, Dataset::Batches(sorted));
        if !fs.is_empty() {
            ctx.store_file_set(alias, fs);
        }

        Ok(())
    }
}
