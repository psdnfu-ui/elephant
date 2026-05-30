//! 算子公共辅助函数（Arrow 版本）。

use std::sync::Arc;

use arrow::datatypes::Schema;
use arrow::record_batch::RecordBatch;

use elephant_common::error::PipelineError;
use elephant_common::FileSet;
use elephant_config::config::Step;
use elephant_context::{Dataset, ExecutionContext};

/// 已预执行确认的 warning 降为 info，否则 warn。
pub fn op_warn(ctx: &mut dyn ExecutionContext, code: &str, msg: &str) {
    if ctx.is_warning_acked(code) {
        ctx.logger().info(&format!("  (已确认) {msg}"));
    } else {
        ctx.logger().warn(msg);
    }
}

/// 解析 join/union 等算子的侧输入文件列表。
pub fn resolve_side_files(
    ctx: &mut dyn ExecutionContext,
    name: &str,
    op_name: &str,
    side: &str,
) -> Result<Vec<std::path::PathBuf>, PipelineError> {
    if name.is_empty() {
        return Ok(vec![]);
    }
    if let Some(fs) = ctx.get_file_set(name) {
        return Ok(fs.files().to_vec());
    }
    let batches: Vec<RecordBatch> = {
        let input = ctx.resolve_input(Some(name))?;
        get_batches(input).to_vec()
    };
    if batches.is_empty() {
        return Ok(vec![]);
    }
    let temp_dir = ctx.step_temp_dir(op_name).join(format!("_{side}"));
    std::fs::create_dir_all(&temp_dir)?;
    let path = temp_dir.join("in_0000.parquet");
    let schema = batches[0].schema();
    elephant_common::write_parquet_batches(&path, &schema, &batches)?;
    Ok(vec![path])
}

/// 解析别名。
pub fn resolve_alias(step: &Step, default: &str) -> String {
    step.alias.clone().unwrap_or_else(|| default.to_string())
}

/// 从 Dataset 获取所有 RecordBatch。
pub fn get_batches(ds: &Dataset) -> &[RecordBatch] {
    ds.batches()
}

/// 获取分片行数（按 shard_size_mb 和每行约 64 字节估算）。
pub fn shard_rows(ctx: &dyn ExecutionContext) -> usize {
    ctx.runtime_config()
        .shard_size_mb
        .map(|mb| mb * 1024 * 1024 / 64)
        .unwrap_or(262_144)
}

/// 获取分片最大字节数（shard_size_mb × 1024²）。
pub fn shard_bytes(ctx: &dyn ExecutionContext) -> usize {
    ctx.runtime_config()
        .shard_size_mb
        .map(|mb| mb * 1024 * 1024)
        .unwrap_or(16 * 1024 * 1024)
}

/// 对 RecordBatch 应用 input_columns 裁剪（算子执行前）。
pub fn apply_input_columns(batch: &RecordBatch, step: &Step) -> Result<RecordBatch, PipelineError> {
    if let Some(ref cols) = step.input_columns {
        let schema = batch.schema();
        let mut new_cols = Vec::new();
        let mut new_fields = Vec::new();
        for col_name in cols {
            let idx = schema
                .index_of(col_name)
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

/// 对 RecordBatch 应用 output_columns 裁剪。
pub fn apply_output_columns(batch: &RecordBatch, step: &Step) -> Result<RecordBatch, PipelineError> {
    if let Some(ref cols) = step.output_columns {
        let schema = batch.schema();
        let mut new_cols = Vec::new();
        let mut new_fields = Vec::new();
        for col_name in cols {
            let idx = schema
                .index_of(col_name)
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

/// 对 output_columns 列表裁剪 batch（无 Step 包装）。
pub fn apply_output_column_list(
    batch: &RecordBatch,
    output_columns: &Option<Vec<String>>,
) -> Result<RecordBatch, PipelineError> {
    if let Some(cols) = output_columns {
        let schema = batch.schema();
        let mut new_cols = Vec::new();
        let mut new_fields = Vec::new();
        for col_name in cols {
            let idx = schema
                .index_of(col_name)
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

/// 将 `shard_map` 输出写入 context（空 schema 占位 + FileSet）。
pub fn store_shard_map_output(
    ctx: &mut dyn ExecutionContext,
    alias: &str,
    out_fs: FileSet,
) -> Result<(), PipelineError> {
    let first_schema = out_fs
        .files()
        .first()
        .and_then(|p| elephant_storage::batch_stream::infer_parquet_schema(p).ok())
        .unwrap_or_else(|| Arc::new(Schema::empty()));
    ctx.store(
        alias.to_string(),
        Dataset::Batches(vec![RecordBatch::new_empty(first_schema)]),
    );
    ctx.store_file_set(alias.to_string(), out_fs);
    Ok(())
}
