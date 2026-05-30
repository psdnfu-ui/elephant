//! 线性 1:1 分片透传处理。

use std::path::PathBuf;
use std::sync::Arc;

use arrow::datatypes::Schema;
use arrow::record_batch::RecordBatch;

use elephant_common::error::PipelineError;
use elephant_common::FileSet;
use elephant_config::config::Step;
use elephant_context::{Dataset, ExecutionContext};
use elephant_storage::batch_stream;

use crate::operations::common::get_batches;

/// 通用线性处理：逐分片读取 → 变换 → 写入单个 Parquet，不并行，不重新分片。
pub fn shard_process<F>(
    step: &Step,
    ctx: &mut dyn ExecutionContext,
    alias: &str,
    f: F,
    op_name: &str,
) -> Result<(), PipelineError>
where
    F: Fn(&RecordBatch) -> Result<RecordBatch, PipelineError> + Send + Sync,
{
    let input_name = step.input.as_deref().unwrap_or("");
    let t = ctx.step_temp_dir(op_name);
    let mut out_files: Vec<PathBuf> = Vec::new();
    let mut first_schema: Option<Arc<Schema>> = None;

    if let Some(fs) = ctx.get_file_set(input_name).cloned() {
        for (i, shard_path) in fs.files().iter().enumerate() {
            let mut processed = Vec::new();
            let mut stream = batch_stream::stream_shard_file(shard_path)?;
            while let Some(batch) = stream.next() {
                processed.push(f(&batch?)?);
            }

            if first_schema.is_none() {
                if let Some(b) = processed.first() {
                    first_schema = Some(b.schema());
                }
            }

            if !processed.is_empty() {
                let schema = processed[0].schema();
                let out_path = t.join(format!("{op_name}_{i:04}.parquet"));
                elephant_common::shard_writer::write_parquet_batches(&out_path, &schema, &processed)?;
                out_files.push(out_path);
            }
        }
        let schema = first_schema.unwrap_or_else(|| Arc::new(Schema::empty()));
        ctx.store(
            alias.to_string(),
            Dataset::Batches(vec![RecordBatch::new_empty(schema.clone())]),
        );
        ctx.store_file_set(alias.to_string(), FileSet::new(out_files));
    } else {
        let input = ctx.resolve_input(step.input.as_deref())?;
        let result: Vec<RecordBatch> = get_batches(input)
            .iter()
            .map(&f)
            .collect::<Result<Vec<_>, _>>()?;
        let schema = result
            .first()
            .map(|b| b.schema())
            .unwrap_or_else(|| Arc::new(Schema::empty()));
        ctx.store(
            alias.to_string(),
            Dataset::Batches(vec![RecordBatch::new_empty(schema.clone())]),
        );
        if !result.is_empty() {
            let out_path = t.join(format!("{op_name}_0000.parquet"));
            elephant_common::shard_writer::write_parquet_batches(&out_path, &schema, &result)?;
            ctx.store_file_set(alias.to_string(), FileSet::single(out_path));
        }
    }
    Ok(())
}
