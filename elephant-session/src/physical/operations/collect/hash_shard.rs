//! v2 核心：Reader(N) → hash route → N 分片队列 → Writer 池

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use arrow::datatypes::Schema;
use arrow::record_batch::RecordBatch;
use parquet::arrow::ArrowWriter;

use elephant_common::error::PipelineError;
use elephant_common::{channel_capacity, parquet_writer_props, FileSet};
use elephant_storage::batch_stream::{self, CsvReadOptions};

use crate::physical::shard::partition_paths_by_size;

use super::route::{add_source_col, route_batch};

const SINGLE_FILE_PARALLEL_THRESHOLD: u64 = 32 * 1024 * 1024;

/// 收集多文件并 hash 分片输出。
#[allow(clippy::too_many_arguments)]
pub(crate) fn collect_hash_shard(
    files: &[PathBuf],
    schema: &Arc<Schema>,
    n_shards: usize,
    shard_by: Option<&[String]>,
    add_source_column: bool,
    temp_dir: &Path,
    read_threads: usize,
    write_threads: usize,
    read_chunk_size: usize,
    window_coefficient: f64,
    csv_opts: &CsvReadOptions,
    max_bytes: usize,
) -> Result<FileSet, PipelineError> {
    use crossbeam_channel::bounded;
    use std::thread;

    let n = n_shards.min(256);
    if n == 0 || files.is_empty() {
        return Ok(FileSet::empty());
    }

    let queue_cap = channel_capacity(max_bytes, window_coefficient, read_chunk_size);
    let mut txs: Vec<crossbeam_channel::Sender<RecordBatch>> = Vec::with_capacity(n);
    let mut rxs: Vec<crossbeam_channel::Receiver<RecordBatch>> = Vec::with_capacity(n);
    for _ in 0..n {
        let (tx, rx) = bounded(queue_cap);
        txs.push(tx);
        rxs.push(rx);
    }

    let first_error: Arc<Mutex<Option<PipelineError>>> = Arc::new(Mutex::new(None));
    let prefix = "collect";
    let n_writers = write_threads.max(1).min(n);

    let mut writer_handles = Vec::with_capacity(n_writers);
    let mut rx_groups: Vec<Vec<crossbeam_channel::Receiver<RecordBatch>>> =
        (0..n_writers).map(|_| Vec::new()).collect();
    for (i, rx) in rxs.into_iter().enumerate() {
        rx_groups[i % n_writers].push(rx);
    }

    for (writer_id, assigned) in rx_groups.into_iter().enumerate() {
        let temp_dir = temp_dir.to_path_buf();
        let schema_w = schema.clone();
        let prefix_w = prefix.to_string();
        let _err = first_error.clone();
        let shard_ids: Vec<usize> = (writer_id..n).step_by(n_writers).collect();

        let h = thread::spawn(move || -> Result<Vec<(usize, PathBuf)>, PipelineError> {
            let mut out = Vec::new();
            for (shard_id, rx) in shard_ids.into_iter().zip(assigned) {
                let path = temp_dir.join(format!("{}_{:04}.parquet", prefix_w, shard_id));
                let file = fs::File::create(&path)?;
                let mut writer =
                    ArrowWriter::try_new(file, schema_w.clone(), Some(parquet_writer_props()))?;
                while let Ok(batch) = rx.recv() {
                    writer.write(&batch)?;
                }
                writer.close()?;
                out.push((shard_id, path));
            }
            Ok(out)
        });
        writer_handles.push(h);
    }

    let n_readers = if files.len() == 1 {
        1
    } else {
        read_threads.min(files.len()).max(1)
    };
    let file_groups = partition_paths_by_size(files, n_readers)?;

    let mut reader_handles = Vec::with_capacity(n_readers);
    for group in file_groups {
        let txs = txs.clone();
        let reader_schema = schema.clone();
        let reader_shard_by = shard_by.map(|s| s.to_vec());
        let reader_add_src = add_source_column;
        let reader_err = first_error.clone();
        let csv_opts = csv_opts.clone();

        reader_handles.push(thread::spawn(move || {
            let result = (|| -> Result<(), PipelineError> {
                for file_path in group {
                    let src_name = file_path
                        .file_name()
                        .and_then(|n| n.to_str())
                        .unwrap_or("unknown");
                    let opts = CsvReadOptions {
                        batch_size: read_chunk_size,
                        ..csv_opts
                    };
                    for batch in batch_stream::read_file_batches(
                        &file_path,
                        reader_schema.clone(),
                        &opts,
                    )? {
                        let mut batch = batch?;
                        if reader_add_src {
                            batch = add_source_col(&batch, src_name);
                        }
                        route_batch(&batch, reader_shard_by.as_deref(), n, &txs)?;
                    }
                }
                Ok(())
            })();
            if let Err(e) = result {
                let mut lock = reader_err.lock().unwrap();
                if lock.is_none() {
                    *lock = Some(e);
                }
            }
        }));
    }
    drop(txs);

    for h in reader_handles {
        if h.join().is_err() {
            let mut lock = first_error.lock().unwrap();
            if lock.is_none() {
                *lock = Some(PipelineError::Operation("collect reader thread panicked".into()));
            }
        }
    }

    let mut paths: Vec<(usize, PathBuf)> = Vec::with_capacity(n);
    for h in writer_handles {
        match h.join() {
            Ok(Ok(shard_paths)) => paths.extend(shard_paths),
            Ok(Err(e)) => {
                let mut lock = first_error.lock().unwrap();
                if lock.is_none() {
                    *lock = Some(e);
                }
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
        for (_, p) in &paths {
            let _ = fs::remove_file(p);
        }
        return Err(e);
    }

    paths.sort_by_key(|(id, _)| *id);
    let paths: Vec<PathBuf> = paths.into_iter().map(|(_, p)| p).collect();
    if paths.is_empty() {
        return Ok(FileSet::empty());
    }
    if let Some(key) = shard_by.map(|s| s.to_vec()) {
        Ok(FileSet::new_sharded(paths, key))
    } else {
        Ok(FileSet::new(paths))
    }
}

#[allow(dead_code)]
pub(crate) fn single_file_parallel_threshold() -> u64 {
    SINGLE_FILE_PARALLEL_THRESHOLD
}
