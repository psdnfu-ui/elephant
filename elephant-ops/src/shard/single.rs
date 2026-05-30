//! 单分片轻路径变换。

use std::path::Path;
use std::sync::atomic::AtomicUsize;
use std::sync::Arc;

use arrow::record_batch::RecordBatch;

use elephant_common::error::PipelineError;
use elephant_common::{FileSet, ShardWriter};
use elephant_storage::batch_stream;

pub fn shard_map_single_with_fn<F>(
    path: &Path,
    max_bytes: usize,
    temp_dir: &Path,
    prefix: &str,
    f: Arc<F>,
) -> Result<FileSet, PipelineError>
where
    F: Fn(RecordBatch) -> Result<RecordBatch, PipelineError> + Send + Sync + 'static,
{
    let counter = Arc::new(AtomicUsize::new(0));
    let mut writer: Option<ShardWriter> = None;
    let mut paths = Vec::new();

    let mut stream = batch_stream::stream_shard_file(path)?;
    while let Some(batch) = stream.next() {
        let processed = f(batch?)?;
        let w = writer.get_or_insert_with(|| {
            ShardWriter::new(
                processed.schema(),
                max_bytes,
                temp_dir.to_path_buf(),
                prefix.to_string(),
                Arc::clone(&counter),
            )
        });
        if w.schema().as_ref() != processed.schema().as_ref() {
            paths.extend(w.flush()?);
            *w = ShardWriter::new(
                processed.schema(),
                max_bytes,
                temp_dir.to_path_buf(),
                prefix.to_string(),
                Arc::clone(&counter),
            );
        }
        paths.extend(w.feed(processed)?);
    }

    if let Some(mut w) = writer {
        paths.extend(w.flush()?);
    }
    paths.sort();
    if paths.is_empty() {
        Ok(FileSet::empty())
    } else {
        Ok(FileSet::new(paths))
    }
}
