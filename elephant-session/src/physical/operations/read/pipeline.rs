//! read 线程模型：单文件 / 多文件并行读取与硬性滚动分片（ShardWriter，非 hash）。

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicUsize;
use std::sync::Arc;
use std::thread;

use arrow::datatypes::Schema;
use arrow::record_batch::RecordBatch;
use crossbeam_channel::{bounded, unbounded, Receiver, Sender};

use elephant_common::error::PipelineError;
use elephant_common::{channel_capacity, FileSet, ShardWriter};
use elephant_storage::batch_stream::{self, BatchStream, CsvReadOptions};

use crate::physical::shard::{partition_indices, partition_paths_by_size};

use super::batch::process_batch;
use super::schema::read_schema_for_file;
use super::sources::ReadContext;

const SINGLE_FILE_PARALLEL_THRESHOLD: u64 = 32 * 1024 * 1024;

#[allow(clippy::too_many_arguments)]
pub fn read_single_file_parallel(
    file_path: &Path,
    target_schema: &Arc<Schema>,
    rc: &ReadContext,
    max_bytes: usize,
    read_threads: usize,
    _write_threads: usize,
    read_chunk_size: usize,
    window_coefficient: f64,
    temp_dir: &Path,
    prefix: &str,
) -> Result<FileSet, PipelineError> {
    let file_schema = read_schema_for_file(file_path, target_schema, rc, &rc.files)?;
    let chan_cap = channel_capacity(max_bytes, window_coefficient, read_chunk_size);
    let (batch_tx, batch_rx) = bounded::<RecordBatch>(chan_cap);
    let (path_tx, path_rx) = unbounded::<PathBuf>();
    let first_error: Arc<std::sync::Mutex<Option<PipelineError>>> =
        Arc::new(std::sync::Mutex::new(None));
    let shard_counter = Arc::new(AtomicUsize::new(0));

    let mut writer_handles = Vec::with_capacity(1);
    {
        let rx = batch_rx.clone();
        let path_tx = path_tx.clone();
        let err = first_error.clone();
        let counter = shard_counter.clone();
        let temp_dir = temp_dir.to_path_buf();
        let prefix = prefix.to_string();
        writer_handles.push(thread::spawn(move || {
            if let Err(e) = parallel_writer_loop(&rx, max_bytes, &temp_dir, &prefix, &path_tx, &counter)
            {
                let mut lock = err.lock().unwrap();
                if lock.is_none() {
                    *lock = Some(e);
                }
            }
        }));
    }
    drop(batch_rx);

    let csv_opts = CsvReadOptions {
        has_header: rc.has_header,
        delimiter: rc.delimiter,
        batch_size: read_chunk_size,
    };
    let mut reader_handles = Vec::new();
    if batch_stream::is_parquet(file_path) {
        let n_groups = batch_stream::parquet_row_group_count(file_path)?.max(1);
        let n_readers = read_threads.min(n_groups).max(1);
        let group_parts = partition_indices(n_groups, n_readers);
        for groups in group_parts {
            let tx = batch_tx.clone();
            let err = first_error.clone();
            let path = file_path.to_path_buf();
            let schema = file_schema.clone();
            let rc = rc.clone();
            reader_handles.push(thread::spawn(move || {
                let result = (|| -> Result<(), PipelineError> {
                    for batch in batch_stream::read_parquet_row_groups(&path, &groups)? {
                        let processed = process_batch(batch?, &path, &schema, &rc)?;
                        tx.send(processed).map_err(|_| {
                            PipelineError::Config("reader channel closed".into())
                        })?;
                    }
                    Ok(())
                })();
                if let Err(e) = result {
                    let mut lock = err.lock().unwrap();
                    if lock.is_none() {
                        *lock = Some(e);
                    }
                }
            }));
        }
    } else {
        let ranges = batch_stream::csv_byte_ranges(file_path, read_threads)?;
        for (start, end) in ranges {
            let tx = batch_tx.clone();
            let err = first_error.clone();
            let path = file_path.to_path_buf();
            let schema = file_schema.clone();
            let rc = rc.clone();
            let opts = csv_opts.clone();
            reader_handles.push(thread::spawn(move || {
                let result = (|| -> Result<(), PipelineError> {
                    for batch in batch_stream::read_csv_byte_range(
                        &path,
                        schema.clone(),
                        &opts,
                        start,
                        end,
                        rc.has_header,
                    )? {
                        let processed = process_batch(batch?, &path, &schema, &rc)?;
                        tx.send(processed).map_err(|_| {
                            PipelineError::Config("reader channel closed".into())
                        })?;
                    }
                    Ok(())
                })();
                if let Err(e) = result {
                    let mut lock = err.lock().unwrap();
                    if lock.is_none() {
                        *lock = Some(e);
                    }
                }
            }));
        }
    }
    drop(batch_tx);
    drop(path_tx);

    for h in reader_handles {
        if h.join().is_err() {
            let mut lock = first_error.lock().unwrap();
            if lock.is_none() {
                *lock = Some(PipelineError::Operation("read: reader thread panicked".into()));
            }
        }
    }
    for h in writer_handles {
        if h.join().is_err() {
            let mut lock = first_error.lock().unwrap();
            if lock.is_none() {
                *lock = Some(PipelineError::Operation("read: writer thread panicked".into()));
            }
        }
    }

    if let Some(e) = first_error.lock().unwrap().take() {
        return Err(e);
    }

    let mut paths: Vec<PathBuf> = path_rx.try_iter().collect();
    paths.sort();
    if paths.is_empty() {
        Ok(FileSet::empty())
    } else {
        Ok(FileSet::new(paths))
    }
}

fn parallel_writer_loop(
    rx: &Receiver<RecordBatch>,
    max_bytes: usize,
    temp_dir: &Path,
    prefix: &str,
    path_tx: &Sender<PathBuf>,
    counter: &Arc<AtomicUsize>,
) -> Result<(), PipelineError> {
    let mut writer: Option<ShardWriter> = None;
    loop {
        match rx.recv() {
            Ok(batch) => {
                let w = writer.get_or_insert_with(|| {
                    ShardWriter::new(
                        batch.schema(),
                        max_bytes,
                        temp_dir.to_path_buf(),
                        prefix.to_string(),
                        Arc::clone(counter),
                    )
                });
                if w.schema().as_ref() != batch.schema().as_ref() {
                    for path in w.flush()? {
                        path_tx
                            .send(path)
                            .map_err(|_| PipelineError::Config("path channel closed".into()))?;
                    }
                    *w = ShardWriter::new(
                        batch.schema(),
                        max_bytes,
                        temp_dir.to_path_buf(),
                        prefix.to_string(),
                        Arc::clone(counter),
                    );
                }
                for path in w.feed(batch)? {
                    path_tx
                        .send(path)
                        .map_err(|_| PipelineError::Config("path channel closed".into()))?;
                }
            }
            Err(_) => {
                if let Some(mut w) = writer {
                    for path in w.flush()? {
                        path_tx
                            .send(path)
                            .map_err(|_| PipelineError::Config("path channel closed".into()))?;
                    }
                }
                return Ok(());
            }
        }
    }
}

pub fn should_parallel_single_file(file_path: &Path, read_threads: usize) -> bool {
    if read_threads <= 1 {
        return false;
    }
    fs::metadata(file_path)
        .map(|m| m.len() >= SINGLE_FILE_PARALLEL_THRESHOLD)
        .unwrap_or(false)
}

pub fn read_single_file_and_shard(
    file_path: &Path,
    target_schema: &Arc<Schema>,
    rc: &ReadContext,
    max_bytes: usize,
    read_chunk_size: usize,
    temp_dir: &Path,
    prefix: &str,
) -> Result<FileSet, PipelineError> {
    let file_schema = read_schema_for_file(file_path, target_schema, rc, &rc.files)?;
    let counter = Arc::new(AtomicUsize::new(0));
    let mut writer: Option<ShardWriter> = None;
    let mut paths = Vec::new();

    for batch in read_file_batches(file_path, &file_schema, rc, read_chunk_size)? {
        let processed = process_batch(batch?, file_path, target_schema, rc)?;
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

fn read_file_batches(
    file_path: &Path,
    schema: &Arc<Schema>,
    rc: &ReadContext,
    read_chunk_size: usize,
) -> Result<BatchStream, PipelineError> {
    let opts = CsvReadOptions {
        has_header: rc.has_header,
        delimiter: rc.delimiter,
        batch_size: read_chunk_size,
    };
    batch_stream::read_file_batches(file_path, schema.clone(), &opts)
}

#[allow(clippy::too_many_arguments)]
pub fn read_and_shard(
    rc: &ReadContext,
    schema: &Arc<Schema>,
    max_bytes: usize,
    read_threads: usize,
    _write_threads: usize,
    read_chunk_size: usize,
    window_coefficient: f64,
    temp_dir: &Path,
    prefix: &str,
) -> Result<FileSet, PipelineError> {
    let chan_cap = channel_capacity(max_bytes, window_coefficient, read_chunk_size);
    let (batch_tx, batch_rx) = bounded::<(PathBuf, RecordBatch)>(chan_cap);
    let (path_tx, path_rx) = unbounded::<PathBuf>();

    let first_error: Arc<std::sync::Mutex<Option<PipelineError>>> =
        Arc::new(std::sync::Mutex::new(None));
    let shard_counter = Arc::new(AtomicUsize::new(0));

    let n_readers = read_threads.min(rc.files.len()).max(1);
    let file_groups = partition_paths_by_size(&rc.files, n_readers)?;

    let mut writer_handles = Vec::with_capacity(1);
    {
        let rx = batch_rx.clone();
        let path_tx = path_tx.clone();
        let err = first_error.clone();
        let counter = shard_counter.clone();
        let schema_w = schema.clone();
        let temp_dir = temp_dir.to_path_buf();
        let prefix = prefix.to_string();

        writer_handles.push(thread::spawn(move || {
            if let Err(e) = writer_loop(&rx, &schema_w, max_bytes, &temp_dir, &prefix, &path_tx, &counter) {
                let mut lock = err.lock().unwrap();
                if lock.is_none() {
                    *lock = Some(e);
                }
            }
        }));
    }
    drop(batch_rx);

    let mut reader_handles = Vec::with_capacity(n_readers);
    for group in file_groups {
        let tx = batch_tx.clone();
        let err = first_error.clone();
        let schema_r = schema.clone();
        let rc = rc.clone();

        reader_handles.push(thread::spawn(move || {
            let result = (|| -> Result<(), PipelineError> {
                for file_path in group {
                    let file_schema =
                        read_schema_for_file(&file_path, &schema_r, &rc, &rc.files)?;
                    for batch in read_file_batches(&file_path, &file_schema, &rc, read_chunk_size)? {
                        let processed = process_batch(batch?, &file_path, &schema_r, &rc)?;
                        tx.send((file_path.clone(), processed)).map_err(|_| {
                            PipelineError::Config("reader channel closed".into())
                        })?;
                    }
                }
                Ok(())
            })();
            if let Err(e) = result {
                let mut lock = err.lock().unwrap();
                if lock.is_none() {
                    *lock = Some(e);
                }
            }
        }));
    }
    drop(batch_tx);
    drop(path_tx);

    for h in reader_handles {
        if h.join().is_err() {
            let mut lock = first_error.lock().unwrap();
            if lock.is_none() {
                *lock = Some(PipelineError::Operation("read: reader thread panicked".into()));
            }
        }
    }

    for h in writer_handles {
        if h.join().is_err() {
            let mut lock = first_error.lock().unwrap();
            if lock.is_none() {
                *lock = Some(PipelineError::Operation("read: writer thread panicked".into()));
            }
        }
    }

    if let Some(e) = first_error.lock().unwrap().take() {
        return Err(e);
    }

    let mut paths: Vec<PathBuf> = path_rx.try_iter().collect();
    paths.sort();
    if paths.is_empty() {
        Ok(FileSet::empty())
    } else {
        Ok(FileSet::new(paths))
    }
}

fn writer_loop(
    rx: &Receiver<(PathBuf, RecordBatch)>,
    _schema: &Arc<Schema>,
    max_bytes: usize,
    temp_dir: &Path,
    prefix: &str,
    path_tx: &Sender<PathBuf>,
    counter: &Arc<AtomicUsize>,
) -> Result<(), PipelineError> {
    let mut writer: Option<ShardWriter> = None;

    loop {
        match rx.recv() {
            Ok((_path, batch)) => {
                let w = writer.get_or_insert_with(|| {
                    ShardWriter::new(
                        batch.schema(),
                        max_bytes,
                        temp_dir.to_path_buf(),
                        prefix.to_string(),
                        Arc::clone(counter),
                    )
                });
                if w.schema().as_ref() != batch.schema().as_ref() {
                    for path in w.flush()? {
                        path_tx
                            .send(path)
                            .map_err(|_| PipelineError::Config("path channel closed".into()))?;
                    }
                    *w = ShardWriter::new(
                        batch.schema(),
                        max_bytes,
                        temp_dir.to_path_buf(),
                        prefix.to_string(),
                        Arc::clone(counter),
                    );
                }
                for path in w.feed(batch)? {
                    path_tx
                        .send(path)
                        .map_err(|_| PipelineError::Config("path channel closed".into()))?;
                }
            }
            Err(_) => {
                if let Some(mut w) = writer {
                    for path in w.flush()? {
                        path_tx
                            .send(path)
                            .map_err(|_| PipelineError::Config("path channel closed".into()))?;
                    }
                }
                return Ok(());
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::physical::shard::partition_paths;

    #[test]
    fn test_partition_paths() {
        let files: Vec<PathBuf> = (0..5).map(|i| PathBuf::from(format!("f{i}.csv"))).collect();
        let parts = partition_paths(&files, 2);
        assert_eq!(parts.len(), 2);
        assert_eq!(parts[0].len(), 3);
        assert_eq!(parts[1].len(), 2);
    }
}
