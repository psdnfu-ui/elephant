//! read — 读取 CSV/Parquet → 按 shard_size_mb 分片输出。
//!
//! 模块拆分：
//!   mod.rs      — ReadOp 入口 + execute
//!   pipeline.rs — read_and_shard / read_single_file（线程模型）
//!   schema.rs   — infer / resolve schema
//!   sources.rs  — 文件收集、glob、远程、压缩 + ReadContext
//!   batch.rs    — process_batch / path_columns / align

mod batch;
mod pipeline;
mod remote;
mod schema;
mod sources;

use arrow::record_batch::RecordBatch;
use elephant_common::error::PipelineError;
use elephant_common::FileSet;
use elephant_config::config::Step;
use elephant_context::{Dataset, ExecutionContext};

use crate::operations::common::{resolve_alias, shard_bytes};
use crate::operations::Operation;

pub use sources::ReadContext;

use pipeline::{read_and_shard, read_single_file_and_shard, read_single_file_parallel, should_parallel_single_file};
use schema::resolve_schema;

#[derive(Default)]
pub struct ReadOp;

impl Operation for ReadOp {
    fn name(&self) -> &'static str { "read" }

    fn execute(&self, step: &Step, ctx: &mut dyn ExecutionContext) -> Result<(), PipelineError> {
        let alias = resolve_alias(step, "src");
        let temp_dir = ctx.step_temp_dir("read");

        let rc = ReadContext::from_step(step, ctx, &temp_dir)?;
        if rc.files.is_empty() {
            ctx.store(alias.clone(), Dataset::Batches(vec![]));
            ctx.store_file_set(alias, FileSet::empty());
            return Ok(());
        }

        let schema = resolve_schema(&rc, ctx, &rc.files)?;
        let cfg = ctx.runtime_config();
        let max_bytes = shard_bytes(ctx);
        let read_threads = cfg.resolve_read_threads(step);
        let write_threads = cfg.resolve_write_threads(step);
        let read_chunk_size = cfg.read_chunk_size;
        let window_coefficient = cfg.window_coefficient;
        let prefix = format!("read_{alias}");

        let fs = if rc.files.len() == 1 && should_parallel_single_file(&rc.files[0], read_threads) {
            read_single_file_parallel(
                &rc.files[0],
                &schema,
                &rc,
                max_bytes,
                read_threads,
                write_threads,
                read_chunk_size,
                window_coefficient,
                &temp_dir,
                &prefix,
            )?
        } else if rc.files.len() == 1 {
            read_single_file_and_shard(
                &rc.files[0],
                &schema,
                &rc,
                max_bytes,
                read_chunk_size,
                &temp_dir,
                &prefix,
            )?
        } else {
            read_and_shard(
                &rc,
                &schema,
                max_bytes,
                read_threads,
                write_threads,
                read_chunk_size,
                window_coefficient,
                &temp_dir,
                &prefix,
            )?
        };

        ctx.logger().info(&format!(
            "  📦 {} 个文件 → {} 个分片 (≤ {}MB/片, read_threads={}, write_threads={})",
            rc.files.len(),
            fs.len(),
            max_bytes / (1024 * 1024),
            if rc.files.len() == 1 { 1 } else { read_threads.min(rc.files.len()).max(1) },
            if rc.files.len() == 1 && should_parallel_single_file(&rc.files[0], read_threads) {
                write_threads
            } else if rc.files.len() == 1 {
                1
            } else {
                write_threads
            },
        ));

        ctx.store(
            alias.clone(),
            Dataset::Batches(vec![RecordBatch::new_empty(schema.clone())]),
        );
        ctx.store_file_set(alias.clone(), fs);
        Ok(())
    }
}
