//! read — 读取 CSV/Parquet → 按 shard_size_mb **硬性滚动分片**（非 hash）。
//!
//! 分片策略：顺序读取 batch，按 Arrow 内存预算滚动切 Parquet 分片（`ShardWriter`）。
//! 按列 hash 重分片属于 **collect** 的 `shard_by`，read 不支持且会忽略该字段。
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
use elephant_common::{logical_batch_bytes, shard_disk_stats, FileSet};
use elephant_common::config::Step;
use crate::runtime::{Dataset, ExecutionContext};

use crate::physical::operations::common::{resolve_alias, resolve_shard_prefix, shard_bytes};
use crate::physical::operations::Operation;

pub use sources::ReadContext;

use pipeline::{read_and_shard, read_single_file_and_shard, read_single_file_parallel, should_parallel_single_file};
use schema::resolve_schema;

fn estimate_input_bytes(files: &[std::path::PathBuf]) -> u64 {
    files
        .iter()
        .filter_map(|p| std::fs::metadata(p).ok())
        .map(|m| m.len())
        .sum()
}

#[derive(Default)]
pub struct ReadOp;

impl Operation for ReadOp {
    fn name(&self) -> &'static str { "read" }

    fn execute(&self, step: &Step, ctx: &mut dyn ExecutionContext) -> Result<(), PipelineError> {
        let alias = resolve_alias(step, "src");
        let temp_dir = if ctx.sql_cache_enabled() {
            ctx.resolve_work_dir("read")
        } else {
            ctx.allocate_read_staging_dir()
        };

        let rc = ReadContext::from_step(step, ctx, &temp_dir)?;
        if rc.files.is_empty() {
            ctx.store(alias.clone(), Dataset::Batches(vec![]));
            ctx.store_file_set(alias, FileSet::empty());
            return Ok(());
        }

        ctx.logger().info(&format!(
            "  read 开始: staging={}, 源文件 {} 个",
            temp_dir.display(),
            rc.files.len(),
        ));

        let schema = resolve_schema(&rc, ctx, &rc.files)?;
        let cfg = ctx.runtime_config();
        let max_bytes = shard_bytes(ctx);
        let read_threads = cfg.resolve_read_threads(step);
        let write_threads = cfg.resolve_write_threads(step);
        let read_chunk_size = cfg.read_chunk_size;
        let window_coefficient = cfg.window_coefficient;
        let prefix = resolve_shard_prefix(ctx, &format!("read_{alias}"));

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
            "  📦 {} 个文件 → {} 个分片 (Arrow 逻辑预算 {}MB/片, read_threads={}, 硬性滚动单 writer)",
            rc.files.len(),
            fs.len(),
            max_bytes / (1024 * 1024),
            read_threads,
        ));

        if !fs.is_empty() {
            let disk = shard_disk_stats(fs.files());
            let mut logical_total = 0usize;
            for path in fs.files() {
                if let Ok(batches) = FileSet::read_one(path) {
                    logical_total += batches.iter().map(logical_batch_bytes).sum::<usize>();
                }
            }
            let avg_logical_mb = logical_total as f64 / fs.len() as f64 / (1024.0 * 1024.0);
            ctx.logger().info(&format!(
                "  📊 read 分片: {} 片, 磁盘 {:.1}~{:.1}MB/片 (avg {:.1}MB), Arrow 逻辑 avg {:.1}MB/片, staging={}",
                disk.count,
                disk.min_mb,
                disk.max_mb,
                disk.avg_mb,
                avg_logical_mb,
                temp_dir.display(),
            ));

            let input_bytes = estimate_input_bytes(&rc.files);
            if input_bytes > 0 && max_bytes > 0 {
                let expected = (input_bytes as usize).div_ceil(max_bytes).max(1);
                if fs.len() > expected * 3 {
                    ctx.logger().warn(&format!(
                        "  ⚠ read 分片数 {} 远高于预期 ~{}（输入 {:.0}MB / 预算 {}MB），请检查 read_chunk_size 或 shard_size_mb",
                        fs.len(),
                        expected,
                        input_bytes as f64 / (1024.0 * 1024.0),
                        max_bytes / (1024 * 1024),
                    ));
                }
            }
        }

        ctx.store(
            alias.clone(),
            Dataset::Batches(vec![RecordBatch::new_empty(schema.clone())]),
        );
        ctx.store_file_set(alias.clone(), fs);
        Ok(())
    }
}
