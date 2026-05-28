//! 算子公共辅助函数（Arrow 版本）。

use arrow::datatypes::Schema;
use arrow::record_batch::RecordBatch;
use std::sync::Arc;

use elephant_common::error::PipelineError;
use elephant_config::config::Step;
use elephant_context::Dataset;

/// 解析别名。
pub fn resolve_alias(step: &Step, default: &str) -> String {
    step.alias.clone().unwrap_or_else(|| default.to_string())
}

/// 从 Dataset 获取所有 RecordBatch。
pub fn get_batches(ds: &Dataset) -> &[RecordBatch] {
    ds.batches()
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
