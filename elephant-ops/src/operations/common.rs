//! 算子公共辅助函数（Arrow 版本）。

use arrow::datatypes::Schema;
use arrow::record_batch::RecordBatch;
use std::sync::Arc;

use elephant_common::error::PipelineError;
use elephant_common::FileSet;
use elephant_config::config::Step;
use elephant_context::{Context, Dataset};

/// 解析别名。
pub fn resolve_alias(step: &Step, default: &str) -> String {
    step.alias.clone().unwrap_or_else(|| default.to_string())
}

/// 从 Dataset 获取所有 RecordBatch。
pub fn get_batches(ds: &Dataset) -> &[RecordBatch] {
    ds.batches()
}

/// 获取分片行数（按 shard_size_mb 和每行约 64 字节估算）。
/// 16MB → 262,144 行/shard。
pub fn shard_rows(ctx: &Context) -> usize {
    ctx.runtime_config().shard_size_mb
        .map(|mb| mb * 1024 * 1024 / 64).unwrap_or(262_144)
}

/// 获取分片最大字节数（shard_size_mb × 1024²）。
pub fn shard_bytes(ctx: &Context) -> usize {
    ctx.runtime_config().shard_size_mb
        .map(|mb| mb * 1024 * 1024).unwrap_or(16 * 1024 * 1024)
}

/// 通用 shard 处理：有 FileSet → par_process，无 → 串行 fallback。
/// 处理完成后自动 write_shards + store_file_set 透传。
pub fn shard_process<F>(
    step: &Step, ctx: &mut Context, alias: &str,
    f: F, op_name: &str,
) -> Result<(), PipelineError>
where
    F: Fn(&RecordBatch) -> Result<RecordBatch, PipelineError> + Send + Sync,
{
    let input_name = step.input.as_deref().unwrap_or("");
    let result: Vec<RecordBatch> = if let Some(fs) = ctx.get_file_set(input_name) {
        fs.par_process(f)?
    } else {
        let input = ctx.resolve_input(step.input.as_deref())?;
        get_batches(input).iter().map(f).collect::<Result<Vec<_>, _>>()?
    };

    ctx.store(alias.to_string(), Dataset::Batches(result.clone()));
    if !result.is_empty() && ctx.get_file_set(input_name).is_some() {
        let sz = shard_rows(ctx);
        let mb = shard_bytes(ctx);
        let t = ctx.step_temp_dir(op_name);
        let fs = FileSet::write_shards_sized(&result, sz, mb, &t, op_name, 0)?;
        ctx.store_file_set(alias.to_string(), fs);
    }
    Ok(())
}

/// 对 RecordBatch 应用 output_columns 裁剪。
pub fn apply_output_columns(batch: &RecordBatch, step: &Step) -> Result<RecordBatch, PipelineError> {
    if let Some(ref cols) = step.output_columns {
        let schema = batch.schema();
        let mut new_cols = Vec::new();
        let mut new_fields = Vec::new();
        for col_name in cols {
            let idx = schema.index_of(col_name)
                .map_err(|_| PipelineError::Config(format!("列 '{}' 不存在", col_name)))?;
            new_cols.push(batch.column(idx).clone());
            new_fields.push(schema.field(idx).clone());
        }
        let new_schema = Arc::new(Schema::new(new_fields));
        Ok(RecordBatch::try_new(new_schema, new_cols)?)
    } else {
        Ok(batch.clone())
    }
}
