//! Path B：broadcast-right 流式 left join（shard_pipeline）。

use std::path::PathBuf;
use std::sync::Arc;

use arrow::record_batch::RecordBatch;
use elephant_common::error::PipelineError;
use elephant_common::FileSet;

use crate::physical::operations::join::kernel::{self, build_hash_map};
use crate::physical::shard::{shard_pipeline, MapConfig, ShardPipelineParams};

pub fn join_broadcast(
    left_files: &[PathBuf],
    right_batches: Vec<RecordBatch>,
    params: &ShardPipelineParams,
    join_col: &str,
    how: &str,
    suffix: &str,
) -> Result<FileSet, PipelineError> {
    if left_files.is_empty() {
        return Ok(FileSet::empty());
    }
    if right_batches.is_empty() {
        return Ok(FileSet::empty());
    }

    let right_flat = kernel::flatten_batches(&right_batches)?;
    let rc = right_flat
        .schema()
        .index_of(join_col)
        .map_err(|_| PipelineError::Config(format!("右表列 '{join_col}' 不存在")))?;
    let rmap = Arc::new(build_hash_map(&right_flat, rc));
    let right = Arc::new(right_flat);
    let how = Arc::new(how.to_string());
    let suffix = Arc::new(suffix.to_string());
    let join_col = join_col.to_string();

    shard_pipeline(
        left_files,
        params,
        MapConfig::byte_budget(),
        move |batch| {
            if batch.num_rows() == 0 {
                return Ok(batch);
            }
            let lc = batch
                .schema()
                .index_of(&join_col)
                .map_err(|_| PipelineError::Config(format!("左表列 '{join_col}' 不存在")))?;
            kernel::join_batch(&batch, lc, &right, rc, &rmap, &how, &suffix)
        },
    )
}
