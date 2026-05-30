//! v2 核心：Reader(1) → N 分片队列 → N Writer(1:1)

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use arrow::datatypes::Schema;
use arrow::record_batch::RecordBatch;
use parquet::arrow::ArrowWriter;
use parquet::file::properties::WriterProperties;

use elephant_common::error::PipelineError;
use elephant_common::FileSet;
use elephant_storage::batch_stream::{self, CsvReadOptions};

use super::route::{add_source_col, route_batch};

/// 收集多文件并 hash 分片输出。
pub(crate) fn collect_hash_shard(
    files: &[PathBuf],
    schema: &Arc<Schema>,
    n_shards: usize,
    shard_by: Option<&[String]>,
    add_source_column: bool,
    temp_dir: &Path,
) -> Result<FileSet, PipelineError> {
    use crossbeam_channel::bounded;
    use std::thread;

    let n = n_shards.min(256);
    if n == 0 || files.is_empty() {
        return Ok(FileSet::empty());
    }

    let queue_cap: usize = 8;
    let mut txs: Vec<crossbeam_channel::Sender<RecordBatch>> = Vec::with_capacity(n);
    let mut rxs: Vec<crossbeam_channel::Receiver<RecordBatch>> = Vec::with_capacity(n);
    for _ in 0..n {
        let (tx, rx) = bounded(queue_cap);
        txs.push(tx);
        rxs.push(rx);
    }

    let first_error: Arc<Mutex<Option<PipelineError>>> = Arc::new(Mutex::new(None));

    let prefix = "collect";
    let mut writer_handles = Vec::with_capacity(n);
    for (shard_id, rx) in rxs.into_iter().enumerate() {
        let temp_dir = temp_dir.to_path_buf();
        let schema_w = schema.clone();
        let prefix_w = prefix.to_string();
        let h = thread::spawn(move || -> Result<PathBuf, PipelineError> {
            let path = temp_dir.join(format!("{}_{:04}.parquet", prefix_w, shard_id));
            let file = fs::File::create(&path)?;
            let props = WriterProperties::builder()
                .set_max_row_group_size(1024 * 1024)
                .build();
            let mut writer = ArrowWriter::try_new(file, schema_w, Some(props))?;

            while let Ok(batch) = rx.recv() {
                writer.write(&batch)?;
            }
            writer.close()?;
            Ok(path)
        });
        writer_handles.push(h);
    }

    let reader_files = files.to_vec();
    let reader_schema = schema.clone();
    let reader_shard_by = shard_by.map(|s| s.to_vec());
    let reader_add_src = add_source_column;
    let reader_err = first_error.clone();
    let csv_opts = CsvReadOptions { has_header: true, delimiter: b',', batch_size: 50_000 };

    let reader = thread::spawn(move || {
        let result = (|| -> Result<(), PipelineError> {
            for file_path in &reader_files {
                let src_name = file_path.file_name()
                    .and_then(|n| n.to_str())
                    .unwrap_or("unknown");

                for batch in batch_stream::read_file_batches(file_path, reader_schema.clone(), &csv_opts)? {
                    let mut batch = batch?;
                    if reader_add_src { batch = add_source_col(&batch, src_name); }
                    route_batch(&batch, reader_shard_by.as_deref(), n, &txs)?;
                }
            }
            Ok(())
        })();

        if let Err(e) = result {
            let mut lock = reader_err.lock().unwrap();
            if lock.is_none() { *lock = Some(e); }
        }
    });

    if let Err(_panic) = reader.join() {
        let mut lock = first_error.lock().unwrap();
        if lock.is_none() {
            *lock = Some(PipelineError::Operation("collect reader thread panicked".into()));
        }
    }

    let mut paths: Vec<PathBuf> = Vec::with_capacity(n);
    for h in writer_handles {
        match h.join() {
            Ok(Ok(path)) => paths.push(path),
            Ok(Err(e)) => {
                let mut lock = first_error.lock().unwrap();
                if lock.is_none() { *lock = Some(e); }
            }
            Err(_panic) => {
                let mut lock = first_error.lock().unwrap();
                if lock.is_none() {
                    *lock = Some(PipelineError::Operation("collect writer thread panicked".into()));
                }
            }
        }
    }

    if let Some(e) = first_error.lock().unwrap().take() {
        for p in &paths { let _ = fs::remove_file(p); }
        return Err(e);
    }

    paths.sort();
    if paths.is_empty() {
        return Ok(FileSet::empty());
    }
    if let Some(key) = shard_by.map(|s| s.to_vec()) {
        Ok(FileSet::new_sharded(paths, key))
    } else {
        Ok(FileSet::new(paths))
    }
}
