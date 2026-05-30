//! collect — 收集多目录/分片文件 → 流式 hash 分片输出。
//!
//! 架构：预扫描(估算分片数) → Reader(1) → N 个分片队列 → N 个 Writer(1:1 固定分片)
//!
//! v2: 每个分片独立 bounded channel + 独立 writer 线程，禁止多线程共享通道。
//!     Reader 计算 hash → 批量 Arrow take → 直接发送到对应分片队列。
//!     修复浮点数 hash 稳定性，支持背压控制内存。

mod gather;
mod hash_shard;
mod route;

use arrow::record_batch::RecordBatch;

use elephant_common::error::PipelineError;
use elephant_config::config::Step;
use elephant_context::{Dataset, ExecutionContext};

use crate::operations::common::{resolve_alias, shard_bytes};
use crate::operations::Operation;

use gather::{compute_n_shards, count_total_rows, gather_files, infer_schema};
use hash_shard::collect_hash_shard;

#[derive(Default)]
pub struct CollectOp;
impl Operation for CollectOp {
    fn name(&self) -> &'static str { "collect" }
    fn execute(&self, step: &Step, ctx: &mut dyn ExecutionContext) -> Result<(), PipelineError> {
        let alias = resolve_alias(step, "collected");

        let files = gather_files(step, ctx)?;
        if files.is_empty() {
            ctx.store(alias, Dataset::empty());
            return Ok(());
        }

        let schema = infer_schema(&files)?;

        let max_bytes = shard_bytes(ctx);
        let total_rows = count_total_rows(&files)?;
        let n_shards = compute_n_shards(total_rows, max_bytes);
        ctx.logger().info(&format!(
            "  📊 {} 行 → {} 个 hash 分片 (≤ {}MB/片)",
            total_rows, n_shards,
            max_bytes / (1024 * 1024)
        ));

        let shard_by = step.shard_by.clone();
        let add_src = step.add_source_column;
        let temp_dir = ctx.step_temp_dir("collect");

        let fs = collect_hash_shard(
            &files, &schema, n_shards,
            shard_by.as_deref(), add_src, &temp_dir,
        )?;

        ctx.store(alias.clone(), Dataset::Batches(vec![RecordBatch::new_empty(schema)]));
        ctx.store_file_set(alias.clone(), fs);
        Ok(())
    }
}
