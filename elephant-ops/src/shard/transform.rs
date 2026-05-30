//! 并行分片变换（transform 等算子使用）。

use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicUsize;
use std::sync::Arc;
use std::thread;

use arrow::record_batch::RecordBatch;
use crossbeam_channel::{bounded, unbounded, Receiver, Sender};

use elephant_common::error::PipelineError;
use elephant_common::{channel_capacity, FileSet, ShardWriter};
use elephant_config::config::Step;
use elephant_context::ExecutionContext;

use crate::operations::common::{get_batches, shard_bytes};
use crate::shard::single::shard_map_single_with_fn;

/// 并行分片变换并写出。
pub fn shard_transform<F>(
    step: &Step,
    ctx: &mut dyn ExecutionContext,
    input_name: &str,
    op_name: &str,
    prefix: &str,
    f: F,
) -> Result<FileSet, PipelineError>
where
    F: Fn(RecordBatch) -> Result<RecordBatch, PipelineError> + Send + Sync + 'static,
{
    let cfg = ctx.runtime_config();
    let max_bytes = shard_bytes(ctx);
    let read_threads = cfg.resolve_read_threads(step);
    let write_threads = cfg.resolve_write_threads(step);
    let read_chunk_size = cfg.read_chunk_size;
    let window_coefficient = cfg.window_coefficient;
    let temp_dir = ctx.step_temp_dir(op_name);

    let files: Vec<PathBuf> = if let Some(fs) = ctx.get_file_set(input_name) {
        fs.files().to_vec()
    } else {
        let input = ctx.resolve_input(Some(input_name))?;
        let in_dir = temp_dir.join("_input");
        batches_to_temp_files(get_batches(input), &in_dir, "in")?
    };

    if files.is_empty() {
        return Ok(FileSet::empty());
    }

    if files.len() == 1 {
        let f = Arc::new(f);
        return shard_map_single_with_fn(&files[0], max_bytes, &temp_dir, prefix, f);
    }

    let chan_cap = channel_capacity(max_bytes, window_coefficient, read_chunk_size);
    let (batch_tx, batch_rx) = bounded::<RecordBatch>(chan_cap);
    let (path_tx, path_rx) = unbounded::<PathBuf>();

    let first_error: Arc<std::sync::Mutex<Option<PipelineError>>> =
        Arc::new(std::sync::Mutex::new(None));
    let shard_counter = Arc::new(AtomicUsize::new(0));
    let f = Arc::new(f);

    let n_readers = read_threads.min(files.len()).max(1);
    let file_groups = partition_paths(&files, n_readers);

    let mut writer_handles = Vec::with_capacity(write_threads);
    for _ in 0..write_threads {
        let rx = batch_rx.clone();
        let path_tx = path_tx.clone();
        let err = first_error.clone();
        let counter = shard_counter.clone();
        let temp_dir = temp_dir.clone();
        let prefix = prefix.to_string();
        let f = Arc::clone(&f);

        writer_handles.push(thread::spawn(move || {
            if let Err(e) =
                transform_writer_loop(&rx, f.as_ref(), max_bytes, &temp_dir, &prefix, &path_tx, &counter)
            {
                let mut lock = err.lock().unwrap();
                if lock.is_none() {
                    *lock = Some(e);
                }
            }
        }));
    }
    drop(batch_rx);

    let mut reader_handles = Vec::with_capacity(n_readers);
    let op_label = op_name.to_string();
    for group in file_groups {
        let tx = batch_tx.clone();
        let err = first_error.clone();
        let op_label = op_label.clone();
        reader_handles.push(thread::spawn(move || {
            let result = (|| -> Result<(), PipelineError> {
                for shard_path in group {
                    for batch in FileSet::read_one(&shard_path)? {
                        tx.send(batch).map_err(|_| {
                            PipelineError::Config(format!("{op_label} reader channel closed"))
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
                *lock = Some(PipelineError::Operation(format!(
                    "{op_name}: reader thread panicked"
                )));
            }
        }
    }

    for h in writer_handles {
        if h.join().is_err() {
            let mut lock = first_error.lock().unwrap();
            if lock.is_none() {
                *lock = Some(PipelineError::Operation(format!(
                    "{op_name}: writer thread panicked"
                )));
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

fn transform_writer_loop<F>(
    rx: &Receiver<RecordBatch>,
    f: &F,
    max_bytes: usize,
    temp_dir: &Path,
    prefix: &str,
    path_tx: &Sender<PathBuf>,
    counter: &Arc<AtomicUsize>,
) -> Result<(), PipelineError>
where
    F: Fn(RecordBatch) -> Result<RecordBatch, PipelineError> + Send + Sync,
{
    let mut writer: Option<ShardWriter> = None;

    loop {
        match rx.recv() {
            Ok(batch) => {
                let processed = f(batch)?;
                let w = writer.get_or_insert_with(|| {
                    ShardWriter::new(
                        processed.schema(),
                        max_bytes,
                        temp_dir.to_path_buf(),
                        prefix.to_string(),
                        Arc::clone(counter),
                    )
                });
                if w.schema().as_ref() != processed.schema().as_ref() {
                    for p in w.flush()? {
                        path_tx
                            .send(p)
                            .map_err(|_| PipelineError::Config("path channel closed".into()))?;
                    }
                    *w = ShardWriter::new(
                        processed.schema(),
                        max_bytes,
                        temp_dir.to_path_buf(),
                        prefix.to_string(),
                        Arc::clone(counter),
                    );
                }
                for p in w.feed(processed)? {
                    path_tx
                        .send(p)
                        .map_err(|_| PipelineError::Config("path channel closed".into()))?;
                }
            }
            Err(_) => {
                if let Some(mut w) = writer {
                    for p in w.flush()? {
                        path_tx
                            .send(p)
                            .map_err(|_| PipelineError::Config("path channel closed".into()))?;
                    }
                }
                return Ok(());
            }
        }
    }
}

pub fn partition_paths(paths: &[PathBuf], n: usize) -> Vec<Vec<PathBuf>> {
    let mut parts: Vec<Vec<PathBuf>> = (0..n).map(|_| Vec::new()).collect();
    for (i, p) in paths.iter().enumerate() {
        parts[i % n].push(p.clone());
    }
    parts.into_iter().filter(|p| !p.is_empty()).collect()
}

fn batches_to_temp_files(
    batches: &[RecordBatch],
    temp_dir: &Path,
    prefix: &str,
) -> Result<Vec<PathBuf>, PipelineError> {
    if batches.is_empty() {
        return Ok(vec![]);
    }
    std::fs::create_dir_all(temp_dir)?;
    let path = temp_dir.join(format!("{prefix}_0000.parquet"));
    let schema = batches[0].schema();
    elephant_common::shard_writer::write_parquet_batches(&path, &schema, batches)?;
    Ok(vec![path])
}
