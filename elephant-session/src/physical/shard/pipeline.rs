//! read / shard_map / group_by / group_apply 共用的三阶段 FileSet 管线。

use std::path::PathBuf;
use std::sync::Arc;

use arrow::record_batch::RecordBatch;

use elephant_common::error::PipelineError;
use elephant_common::FileSet;

use crate::physical::shard::map::{run_on_files, MapConfig};

/// 与 read 对齐的管线参数（无 Step/Context 依赖）。
#[derive(Debug, Clone)]
pub struct ShardPipelineParams {
    pub op_name: String,
    pub prefix: String,
    pub temp_dir: PathBuf,
    pub max_bytes: usize,
    pub read_threads: usize,
    pub write_threads: usize,
    pub read_chunk_size: usize,
    pub window_coefficient: f64,
    /// 覆盖 worker 线程数（group_apply parallel 时使用）。
    pub worker_threads: Option<usize>,
}

impl ShardPipelineParams {
    pub fn effective_workers(&self, file_count: usize) -> usize {
        self.worker_threads
            .unwrap_or_else(|| self.read_threads.min(file_count.max(1)).max(1))
    }
}

/// Reader → Worker → Writer 三阶段，输入本地 parquet/csv 分片列表。
pub fn shard_pipeline<F>(
    files: &[PathBuf],
    params: &ShardPipelineParams,
    config: MapConfig,
    f: F,
) -> Result<FileSet, PipelineError>
where
    F: Fn(RecordBatch) -> Result<RecordBatch, PipelineError> + Send + Sync + 'static,
{
    if files.is_empty() {
        return Ok(FileSet::empty());
    }
    run_on_files(
        files,
        &params.op_name,
        &params.prefix,
        params.max_bytes,
        params.read_threads,
        params.write_threads,
        params.read_chunk_size,
        params.window_coefficient,
        &params.temp_dir,
        config,
        params.worker_threads,
        Arc::new(f),
    )
}
