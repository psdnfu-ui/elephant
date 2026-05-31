//! collect — 收集多目录/分片文件 → 流式 hash 分片输出。
//!
//! 架构：预扫描(估算分片数) → Reader(N) → hash route → N 个分片队列 → Writer 池

mod gather;
mod hash_shard;
mod route;

use arrow::record_batch::RecordBatch;

use elephant_common::error::PipelineError;
use elephant_common::config::Step;
use crate::runtime::{Dataset, ExecutionContext};

use crate::physical::operations::common::{resolve_alias, shard_bytes};
use crate::physical::operations::Operation;

use gather::{compute_n_shards, count_total_rows, gather_files, infer_schema, infer_csv_options};
use hash_shard::collect_hash_shard;

fn schema_with_source_column(
    schema: std::sync::Arc<arrow::datatypes::Schema>,
    add_source_column: bool,
) -> std::sync::Arc<arrow::datatypes::Schema> {
    if !add_source_column {
        return schema;
    }
    if schema
        .fields()
        .iter()
        .any(|f| f.name() == "_source_file")
    {
        return schema;
    }
    let mut fields: Vec<arrow::datatypes::Field> = schema
        .fields()
        .iter()
        .map(|f| f.as_ref().clone())
        .collect();
    fields.push(arrow::datatypes::Field::new(
        "_source_file",
        arrow::datatypes::DataType::Utf8,
        true,
    ));
    std::sync::Arc::new(arrow::datatypes::Schema::new(fields))
}

#[derive(Default)]
pub struct CollectOp;
impl Operation for CollectOp {
    fn name(&self) -> &'static str { "collect" }
    fn execute(&self, step: &Step, ctx: &mut dyn ExecutionContext) -> Result<(), PipelineError> {
        let alias = resolve_alias(step, "collected");
        let cfg = ctx.runtime_config();

        let files = gather_files(step, ctx)?;
        if files.is_empty() {
            ctx.store(alias, Dataset::empty());
            return Ok(());
        }

        let schema = infer_schema(&files)?;
        let schema = schema_with_source_column(schema, step.add_source_column);
        let csv_opts = infer_csv_options(&files);

        let max_bytes = shard_bytes(ctx);
        let total_rows = count_total_rows(&files)?;
        let n_shards = compute_n_shards(total_rows, max_bytes);
        let read_threads = cfg.resolve_read_threads(step);
        let write_threads = cfg.resolve_write_threads(step);
        let read_chunk_size = cfg.read_chunk_size;
        let window_coefficient = cfg.window_coefficient;
        let effective_read = if files.len() == 1 { 1 } else { read_threads.min(files.len()).max(1) };
        let effective_write = write_threads.max(1).min(n_shards);

        ctx.logger().info(&format!(
            "  📊 {} 行 → {} 个 hash 分片 (≤ {}MB/片, read_threads={}, write_threads={})",
            total_rows,
            n_shards,
            max_bytes / (1024 * 1024),
            effective_read,
            effective_write,
        ));

        let shard_by = step.shard_by.clone();
        let add_src = step.add_source_column;
        let temp_dir = ctx.step_temp_dir("collect");

        let fs = collect_hash_shard(
            &files,
            &schema,
            n_shards,
            shard_by.as_deref(),
            add_src,
            &temp_dir,
            read_threads,
            write_threads,
            read_chunk_size,
            window_coefficient,
            &csv_opts,
            max_bytes,
        )?;

        ctx.store(alias.clone(), Dataset::Batches(vec![RecordBatch::new_empty(schema)]));
        ctx.store_file_set(alias.clone(), fs);
        Ok(())
    }
}
