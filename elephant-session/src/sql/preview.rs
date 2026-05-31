//! SELECT 物化预览结果（CLI 展示用）。

use arrow::record_batch::RecordBatch;

use elephant_common::FileSet;

/// 物化结果 + 可选内存 preview batches（LIMIT 查询）。
#[derive(Debug)]
pub struct QueryPreview {
    pub file_set: FileSet,
    pub preview_batches: Option<Vec<RecordBatch>>,
    pub row_limit: Option<usize>,
}
