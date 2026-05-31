//! write 流式管线：Reader → Worker → Writer（与 read 同构）。

use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::thread;

use arrow::csv::WriterBuilder as CsvWriterBuilder;
use arrow::datatypes::Schema;
use arrow::record_batch::RecordBatch;
use crossbeam_channel::bounded;
use parquet::arrow::ArrowWriter;

use elephant_common::error::PipelineError;
use elephant_common::{channel_capacity, parquet_writer_props, FileSet, GroupMeta};
use elephant_common::config::{Step, TargetDef};
use elephant_common::WriteMergeMode;
use crate::runtime::ExecutionContext;
use elephant_storage::batch_stream;

use crate::physical::operations::common::{apply_input_columns, apply_output_columns, shard_bytes};
use crate::physical::operations::group_by::merge::merge_from_group_meta;
use crate::physical::shard::partition_indices;

const SINGLE_FILE_PARALLEL_THRESHOLD: u64 = 32 * 1024 * 1024;

/// 将输入分片流式写出到 target 路径。
#[allow(clippy::too_many_arguments)]
pub fn write_streaming(
    step: &Step,
    ctx: &mut dyn ExecutionContext,
    files: &[PathBuf],
    target: &TargetDef,
    output_path: &Path,
    temp_dir: &Path,
    merge_mode: WriteMergeMode,
    group_meta: Option<&GroupMeta>,
) -> Result<(), PipelineError> {
    if files.is_empty() {
        return write_empty_target(ctx, target);
    }

    if merge_mode == WriteMergeMode::GroupKeyMerge
        && let Some(meta) = group_meta {
            return write_group_key_merge(step, files, output_path, meta);
        }

    let cfg = ctx.runtime_config();
    let read_threads = cfg.resolve_read_threads(step);
    let write_threads = cfg.resolve_write_threads(step);
    let read_chunk_size = cfg.read_chunk_size;
    let window_coefficient = cfg.window_coefficient;
    let max_bytes = shard_bytes(ctx);
    let shards_in = files.len();

    let result = if files.len() == 1 {
        let path = &files[0];
        let large = std::fs::metadata(path)
            .map(|m| m.len() >= SINGLE_FILE_PARALLEL_THRESHOLD)
            .unwrap_or(false);
        if read_threads > 1 && large && batch_stream::is_parquet(path) {
            write_single_parquet_parallel(
                step,
                path,
                output_path,
                read_threads,
                write_threads,
                window_coefficient,
                max_bytes,
            )
        } else {
            write_files_to_target(step, files, output_path)
        }
    } else if merge_mode == WriteMergeMode::OrderedShardConcat {
        write_files_to_target(step, files, output_path)
    } else {
        write_multi_shard_pipeline(
            step,
            files,
            output_path,
            temp_dir,
            read_threads,
            write_threads,
            read_chunk_size,
            window_coefficient,
            max_bytes,
        )
    };

    if result.is_ok() {
        ctx.logger().info(&format!(
            "  write: shards_in={shards_in} read_threads={read_threads} write_threads={write_threads} → {}",
            output_path.display()
        ));
    }
    result
}

fn write_group_key_merge(
    step: &Step,
    files: &[PathBuf],
    output_path: &Path,
    meta: &GroupMeta,
) -> Result<(), PipelineError> {
    let partial = FileSet::new(files.to_vec());
    let merged = merge_from_group_meta(&partial, meta)?;
    let mut sink = TargetSink::new(output_path)?;
    if merged.num_rows() > 0 {
        let batch = transform_batch(step, merged)?;
        sink.write_batch(&batch)?;
    }
    sink.finish()
}

fn write_empty_target(
    ctx: &dyn ExecutionContext,
    target: &TargetDef,
) -> Result<(), PipelineError> {
    let writer_type = writer_type_for_path(&target.path);
    let schema = Schema::empty();
    if let Some(writer) = ctx.io_registry().get_writer(writer_type) {
        writer.write(target, &[], &schema)?;
    }
    Ok(())
}

fn write_files_to_target(
    step: &Step,
    files: &[PathBuf],
    output_path: &Path,
) -> Result<(), PipelineError> {
    let mut sink = TargetSink::new(output_path)?;
    for path in files {
        let stream = batch_stream::stream_shard_file(path)?;
        for batch in stream {
            let batch = transform_batch(step, batch?)?;
            if batch.num_rows() > 0 {
                sink.write_batch(&batch)?;
            }
        }
    }
    sink.finish()
}

/// 多分片：Reader 并行读 → Worker 写 temp part → 顺序 merge 到目标文件。
#[allow(clippy::too_many_arguments)]
fn write_multi_shard_pipeline(
    step: &Step,
    files: &[PathBuf],
    output_path: &Path,
    temp_dir: &Path,
    read_threads: usize,
    _write_threads: usize,
    _read_chunk_size: usize,
    _window_coefficient: f64,
    _max_bytes: usize,
) -> Result<(), PipelineError> {
    let parts_dir = temp_dir.join("parts");
    std::fs::create_dir_all(&parts_dir)?;

    let first_error: Arc<std::sync::Mutex<Option<PipelineError>>> =
        Arc::new(std::sync::Mutex::new(None));
    let next_idx = Arc::new(AtomicUsize::new(0));
    let n_workers = read_threads.min(files.len()).max(1);
    let step_c = step.clone();
    let files_vec: Vec<PathBuf> = files.to_vec();

    let mut handles = Vec::with_capacity(n_workers);
    for _ in 0..n_workers {
        let next_idx = Arc::clone(&next_idx);
        let err = Arc::clone(&first_error);
        let step = step_c.clone();
        let files_vec = files_vec.clone();
        let parts_dir = parts_dir.clone();

        handles.push(thread::spawn(move || {
            loop {
                if err.lock().unwrap().is_some() {
                    break;
                }
                let i = next_idx.fetch_add(1, Ordering::Relaxed);
                if i >= files_vec.len() {
                    break;
                }
                let part_path = parts_dir.join(format!("part_{i:04}.parquet"));
                let result = stream_file_to_part(&files_vec[i], &part_path, &step);
                if let Err(e) = result {
                    let mut lock = err.lock().unwrap();
                    if lock.is_none() {
                        *lock = Some(e);
                    }
                    break;
                }
            }
        }));
    }

    for h in handles {
        if h.join().is_err() {
            let mut lock = first_error.lock().unwrap();
            if lock.is_none() {
                *lock = Some(PipelineError::Operation("write: reader panicked".into()));
            }
        }
    }

    if let Some(e) = first_error.lock().unwrap().take() {
        return Err(e);
    }

    write_files_to_target(step, &collect_parts(&parts_dir, files.len())?, output_path)
}

fn collect_parts(parts_dir: &Path, n: usize) -> Result<Vec<PathBuf>, PipelineError> {
    let mut paths = Vec::new();
    for i in 0..n {
        let p = parts_dir.join(format!("part_{i:04}.parquet"));
        if p.exists() {
            paths.push(p);
        }
    }
    Ok(paths)
}

fn stream_file_to_part(input: &Path, part_path: &Path, step: &Step) -> Result<(), PipelineError> {
    let stream = batch_stream::stream_shard_file(input)?;
    let mut batches = Vec::new();
    for batch in stream {
        let batch = transform_batch(step, batch?)?;
        if batch.num_rows() > 0 {
            batches.push(batch);
        }
    }
    if batches.is_empty() {
        return Ok(());
    }
    let merged = if batches.len() == 1 {
        batches.into_iter().next().unwrap()
    } else {
        arrow::compute::concat_batches(&batches[0].schema(), &batches)?
    };
    elephant_common::write_parquet_batches(part_path, &merged.schema(), &[merged])?;
    Ok(())
}

fn write_single_parquet_parallel(
    step: &Step,
    path: &Path,
    output_path: &Path,
    read_threads: usize,
    _write_threads: usize,
    window_coefficient: f64,
    max_bytes: usize,
) -> Result<(), PipelineError> {
    let chan_cap = channel_capacity(max_bytes, window_coefficient, 50000);
    let (batch_tx, batch_rx) = bounded(chan_cap);
    let first_error: Arc<std::sync::Mutex<Option<PipelineError>>> =
        Arc::new(std::sync::Mutex::new(None));

    let step_w = step.clone();
    let output = output_path.to_path_buf();
    let err = Arc::clone(&first_error);
    let writer_handle = thread::spawn(move || {
        let result = (|| -> Result<(), PipelineError> {
            let mut sink = TargetSink::new(&output)?;
            while let Ok(batch) = batch_rx.recv() {
                let batch = transform_batch(&step_w, batch)?;
                if batch.num_rows() > 0 {
                    sink.write_batch(&batch)?;
                }
            }
            sink.finish()
        })();
        if let Err(e) = result {
            let mut lock = err.lock().unwrap();
            if lock.is_none() {
                *lock = Some(e);
            }
        }
    });

    let n_groups = batch_stream::parquet_row_group_count(path)?.max(1);
    let n_readers = read_threads.min(n_groups).max(1);
    let group_parts = partition_indices(n_groups, n_readers);
    let mut reader_handles = Vec::new();
    for groups in group_parts {
        let tx = batch_tx.clone();
        let err = Arc::clone(&first_error);
        let path = path.to_path_buf();
        reader_handles.push(thread::spawn(move || {
            let result = (|| -> Result<(), PipelineError> {
                for batch in batch_stream::read_parquet_row_groups(&path, &groups)? {
                    tx.send(batch?).map_err(|_| {
                        PipelineError::Operation("write: batch channel closed".into())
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
    drop(batch_tx);

    join_handles(reader_handles, &first_error)?;
    if writer_handle.join().is_err() {
        let mut lock = first_error.lock().unwrap();
        if lock.is_none() {
            *lock = Some(PipelineError::Operation("write: sink panicked".into()));
        }
    }

    first_error
        .lock()
        .unwrap()
        .take()
        .map_or(Ok(()), Err)
}

fn transform_batch(step: &Step, batch: RecordBatch) -> Result<RecordBatch, PipelineError> {
    let batch = apply_input_columns(&batch, step)?;
    apply_output_columns(&batch, step)
}

fn join_handles(
    handles: Vec<thread::JoinHandle<()>>,
    first_error: &Arc<std::sync::Mutex<Option<PipelineError>>>,
) -> Result<(), PipelineError> {
    for h in handles {
        if h.join().is_err() {
            let mut lock = first_error.lock().unwrap();
            if lock.is_none() {
                *lock = Some(PipelineError::Operation("write: thread panicked".into()));
            }
        }
    }
    Ok(())
}

struct TargetSink {
    path: PathBuf,
    csv: Option<arrow::csv::Writer<File>>,
    parquet: Option<ArrowWriter<File>>,
}

impl TargetSink {
    fn new(path: &Path) -> Result<Self, PipelineError> {
        Ok(Self {
            path: path.to_path_buf(),
            csv: None,
            parquet: None,
        })
    }

    fn write_batch(&mut self, batch: &RecordBatch) -> Result<(), PipelineError> {
        let is_parquet = self
            .path
            .extension()
            .and_then(|e| e.to_str())
            .is_some_and(|e| e.eq_ignore_ascii_case("parquet"));

        if is_parquet {
            if self.parquet.is_none() {
                let file = File::create(&self.path)?;
                self.parquet = Some(ArrowWriter::try_new(
                    file,
                    batch.schema(),
                    Some(parquet_writer_props()),
                )?);
            }
            self.parquet.as_mut().unwrap().write(batch)?;
        } else if self.csv.is_none() {
            let file = File::create(&self.path)?;
            self.csv = Some(CsvWriterBuilder::new().build(file));
        }
        if let Some(w) = self.csv.as_mut() {
            w.write(batch)?;
        }
        Ok(())
    }

    fn finish(self) -> Result<(), PipelineError> {
        if let Some(w) = self.parquet {
            w.close()?;
        }
        Ok(())
    }
}

pub fn writer_type_for_path(path: &str) -> &'static str {
    if Path::new(path)
        .extension()
        .and_then(|e| e.to_str())
        .is_some_and(|e| e.eq_ignore_ascii_case("parquet"))
    {
        "parquet"
    } else {
        "csv"
    }
}

/// 外部导出路径格式校验（仅 `.parquet` / `.csv`）。
pub fn export_format_for_path(path: &str) -> Result<&'static str, PipelineError> {
    match Path::new(path).extension().and_then(|e| e.to_str()) {
        Some(ext) if ext.eq_ignore_ascii_case("parquet") => Ok("parquet"),
        Some(ext) if ext.eq_ignore_ascii_case("csv") => Ok("csv"),
        Some(ext) => Err(PipelineError::Config(format!(
            "unsupported export format '.{ext}'; use .parquet or .csv"
        ))),
        None => Err(PipelineError::Config(
            "export path must have .parquet or .csv extension".into(),
        )),
    }
}
