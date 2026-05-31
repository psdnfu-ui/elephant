//! 算子公共辅助函数（Arrow 版本）。

use std::sync::Arc;

use arrow::array::ArrayRef;
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;

use elephant_common::error::PipelineError;
use elephant_common::FileSet;
use elephant_common::config::Step;
use crate::runtime::{Dataset, ExecutionContext};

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
    let temp_dir = ctx.resolve_work_dir(op_name).join(format!("_{side}"));
    std::fs::create_dir_all(&temp_dir)?;
    let path = temp_dir.join("in_0000.parquet");
    let schema = batches[0].schema();
    elephant_common::write_parquet_batches(&path, &schema, &batches)?;
    Ok(vec![path])
}

/// 解析分片输出前缀（SQL 缓存路径下为 `shard`）。
pub fn resolve_shard_prefix(ctx: &dyn ExecutionContext, default: &str) -> String {
    ctx.output_shard_prefix()
        .map(|s| s.to_string())
        .unwrap_or_else(|| default.to_string())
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

/// 将字符串列合并进 batch（替换同名列或追加新列）。
pub fn merge_string_column(
    batch: &RecordBatch,
    column: &str,
    alias: Option<&str>,
    new_arr: ArrayRef,
) -> Result<RecordBatch, PipelineError> {
    let schema = batch.schema();
    let out_col_name = alias.unwrap_or(column);
    let new_field = Field::new(out_col_name, DataType::Utf8, true);

    let mut new_fields = Vec::with_capacity(schema.fields().len() + 1);
    let mut new_cols = Vec::with_capacity(schema.fields().len() + 1);
    let mut replaced = false;

    for (i, field) in schema.fields().iter().enumerate() {
        if field.name() == out_col_name {
            new_fields.push(new_field.clone());
            new_cols.push(new_arr.clone());
            replaced = true;
        } else {
            new_fields.push(field.as_ref().clone());
            new_cols.push(batch.column(i).clone());
        }
    }

    if !replaced {
        new_fields.push(new_field);
        new_cols.push(new_arr);
    }

    Ok(RecordBatch::try_new(Arc::new(Schema::new(new_fields)), new_cols)?)
}

/// 对 RecordBatch 应用 input_columns 裁剪（算子执行前）。
pub fn apply_input_columns(batch: &RecordBatch, step: &Step) -> Result<RecordBatch, PipelineError> {
    apply_columns(batch, step.input_columns.as_deref())
}

/// 按列名列表裁剪 RecordBatch。
pub fn apply_columns(batch: &RecordBatch, cols: Option<&[String]>) -> Result<RecordBatch, PipelineError> {
    if let Some(cols) = cols {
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
