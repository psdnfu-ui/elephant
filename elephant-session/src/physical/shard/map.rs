//! 九算子统一三阶段分片映射：reader → worker → writer。

use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::thread;

use arrow::datatypes::Schema;
use arrow::record_batch::RecordBatch;
use crossbeam_channel::{bounded, unbounded, Receiver, Sender};
use parquet::arrow::ArrowWriter;

use elephant_common::error::PipelineError;
use elephant_common::shard_writer::parquet_writer_props;
use elephant_common::{channel_capacity, write_parquet_batches, FileSet, ShardWriter};
use elephant_common::config::Step;
use crate::runtime::ExecutionContext;
use elephant_storage::batch_stream;

use crate::physical::operations::common::{get_batches, shard_bytes};
use crate::physical::shard::{partition_indices, partition_paths_by_size};

const SINGLE_FILE_PARALLEL_MIN_BYTES: u64 = 32 * 1024 * 1024;

/// 写盘模式：保分片布局 vs 按 byte 预算滚动。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OutputMode {
    /// 1 输入分片 → 1 输出 parquet（保 co-location）。
    PreserveShardLayout,
    /// `ShardWriter` 按 `shard_size_mb` 滚动切分。
    ByteBudget,
}

/// 九算子共用配置。
#[derive(Debug, Clone, Copy)]
pub struct MapConfig {
    pub output_mode: OutputMode,
    /// 单大文件是否启用 row-group / byte-range 并行读。
    pub single_file_parallel: bool,
    /// 忽略 32MB 门槛，单文件也走 reader→worker→writer 三阶段并行。
    pub parallel_single_file: bool,
}

impl MapConfig {
    pub fn preserve_layout() -> Self {
        Self {
            output_mode: OutputMode::PreserveShardLayout,
            single_file_parallel: true,
            parallel_single_file: false,
        }
    }

    pub fn byte_budget() -> Self {
        Self {
            output_mode: OutputMode::ByteBudget,
            single_file_parallel: true,
            parallel_single_file: false,
        }
    }

    /// transform 等 CPU 密集算子：单文件也启用 worker 池。
    pub fn transform() -> Self {
        Self {
            output_mode: OutputMode::ByteBudget,
            single_file_parallel: true,
            parallel_single_file: true,
        }
    }
}

/// 并行分片 batch 映射并写出（无 hash）。
pub fn shard_map<F>(
    step: &Step,
    ctx: &mut dyn ExecutionContext,
    input_name: &str,
    op_name: &str,
    prefix: &str,
    config: MapConfig,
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
    let temp_dir = ctx.resolve_work_dir(op_name);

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

    let f = Arc::new(f);
    let result = run_on_files(
        &files,
        op_name,
        prefix,
        max_bytes,
        read_threads,
        write_threads,
        read_chunk_size,
        window_coefficient,
        &temp_dir,
        config,
        None,
        f,
    );

    if let Ok(ref fs) = result {
        let shards_in = files.len();
        let single_parallel = shards_in == 1
            && read_threads > 1
            && (config.parallel_single_file
                || (config.single_file_parallel
                    && std::fs::metadata(&files[0])
                        .map(|m| m.len() >= SINGLE_FILE_PARALLEL_MIN_BYTES)
                        .unwrap_or(false)));
        let effective_read = if single_parallel {
            read_threads
        } else if shards_in <= 1 {
            1
        } else {
            read_threads.min(shards_in).max(1)
        };
        let effective_write = if single_parallel || shards_in > 1 {
            write_threads
        } else {
            1
        };
        let max_mb = max_bytes / (1024 * 1024);
        ctx.logger().info(&format!(
            "  ⚙️  {op_name}: shards_in={shards_in} shards_out={} read_threads={effective_read} write_threads={effective_write} (≤ {max_mb}MB/片)",
            fs.len(),
        ));
    }

    result
}

/// 对已有文件列表执行 shard_map 内核（供 shard_pipeline 复用）。
#[allow(clippy::too_many_arguments)]
pub(crate) fn run_on_files<F>(
    files: &[PathBuf],
    op_name: &str,
    prefix: &str,
    max_bytes: usize,
    read_threads: usize,
    write_threads: usize,
    read_chunk_size: usize,
    window_coefficient: f64,
    temp_dir: &Path,
    config: MapConfig,
    worker_threads: Option<usize>,
    f: Arc<F>,
) -> Result<FileSet, PipelineError>
where
    F: Fn(RecordBatch) -> Result<RecordBatch, PipelineError> + Send + Sync + 'static,
{
    if files.is_empty() {
        return Ok(FileSet::empty());
    }
    let workers = worker_threads
        .unwrap_or_else(|| read_threads.min(files.len()).max(1));

    if files.len() == 1 {
        let large = config.single_file_parallel
            && std::fs::metadata(&files[0])
                .map(|m| m.len() >= SINGLE_FILE_PARALLEL_MIN_BYTES)
                .unwrap_or(false);
        if read_threads > 1 && (large || config.parallel_single_file) {
            return shard_map_single_parallel(
                &files[0],
                op_name,
                prefix,
                max_bytes,
                read_threads,
                write_threads,
                read_chunk_size,
                window_coefficient,
                temp_dir,
                config.output_mode,
                f,
            );
        }
        if config.output_mode == OutputMode::PreserveShardLayout {
            return shard_map_single_layout(&files[0], temp_dir, prefix, f);
        }
        return shard_map_single_byte_budget(&files[0], max_bytes, temp_dir, prefix, f);
    }

    match config.output_mode {
        OutputMode::PreserveShardLayout => shard_map_layout_multi(
            files,
            op_name,
            prefix,
            workers,
            temp_dir,
            f,
        ),
        OutputMode::ByteBudget => shard_map_byte_budget_multi(
            files,
            op_name,
            prefix,
            max_bytes,
            read_threads,
            write_threads,
            read_chunk_size,
            window_coefficient,
            temp_dir,
            f,
        ),
    }
}

fn shard_map_single_byte_budget<F>(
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

    let stream = batch_stream::stream_shard_file(path)?;
    for batch in stream {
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
    Ok(if paths.is_empty() {
        FileSet::empty()
    } else {
        FileSet::new(paths)
    })
}

fn shard_map_single_layout<F>(
    path: &Path,
    temp_dir: &Path,
    prefix: &str,
    f: Arc<F>,
) -> Result<FileSet, PipelineError>
where
    F: Fn(RecordBatch) -> Result<RecordBatch, PipelineError> + Send + Sync + 'static,
{
    let out_path = temp_dir.join(format!("{prefix}_0000.parquet"));
    let wrote = map_one_shard_to_path(path, &out_path, f)?;
    Ok(if wrote {
        FileSet::single(out_path)
    } else {
        FileSet::empty()
    })
}

fn shard_map_layout_multi<F>(
    files: &[PathBuf],
    op_name: &str,
    prefix: &str,
    read_threads: usize,
    temp_dir: &Path,
    f: Arc<F>,
) -> Result<FileSet, PipelineError>
where
    F: Fn(RecordBatch) -> Result<RecordBatch, PipelineError> + Send + Sync + 'static,
{
    let n_workers = read_threads.min(files.len()).max(1);
    let next_idx = Arc::new(AtomicUsize::new(0));
    let results: Arc<std::sync::Mutex<Vec<(usize, PathBuf)>>> =
        Arc::new(std::sync::Mutex::new(Vec::new()));
    let first_error: Arc<std::sync::Mutex<Option<PipelineError>>> =
        Arc::new(std::sync::Mutex::new(None));

    let mut handles = Vec::with_capacity(n_workers);
    for _ in 0..n_workers {
        let next_idx = Arc::clone(&next_idx);
        let results = Arc::clone(&results);
        let err = Arc::clone(&first_error);
        let f = Arc::clone(&f);
        let files: Vec<PathBuf> = files.to_vec();
        let temp_dir = temp_dir.to_path_buf();
        let prefix = prefix.to_string();
        let op_name = op_name.to_string();

        handles.push(thread::spawn(move || {
            loop {
                if err.lock().unwrap().is_some() {
                    break;
                }
                let i = next_idx.fetch_add(1, Ordering::Relaxed);
                if i >= files.len() {
                    break;
                }
                let out_path = temp_dir.join(format!("{prefix}_{i:04}.parquet"));
                match map_one_shard_to_path(&files[i], &out_path, Arc::clone(&f)) {
                    Ok(true) => results.lock().unwrap().push((i, out_path)),
                    Ok(false) => {}
                    Err(e) => {
                        let mut lock = err.lock().unwrap();
                        if lock.is_none() {
                            *lock = Some(e);
                        }
                        break;
                    }
                }
            }
            let _ = op_name;
        }));
    }

    for h in handles {
        if h.join().is_err() {
            let mut lock = first_error.lock().unwrap();
            if lock.is_none() {
                *lock = Some(PipelineError::Operation(format!(
                    "{op_name}: layout worker panicked"
                )));
            }
        }
    }

    if let Some(e) = first_error.lock().unwrap().take() {
        return Err(e);
    }

    let mut paths: Vec<(usize, PathBuf)> = results.lock().unwrap().drain(..).collect();
    paths.sort_by_key(|(i, _)| *i);
    let out: Vec<PathBuf> = paths.into_iter().map(|(_, p)| p).collect();
    Ok(if out.is_empty() {
        FileSet::empty()
    } else {
        FileSet::new(out)
    })
}

fn map_one_shard_to_path<F>(
    input: &Path,
    output: &Path,
    f: Arc<F>,
) -> Result<bool, PipelineError>
where
    F: Fn(RecordBatch) -> Result<RecordBatch, PipelineError> + Send + Sync + 'static,
{
    let mut incremental: Option<IncrementalParquetWriter> = None;
    let mut wrote_any = false;
    let stream = batch_stream::stream_shard_file(input)?;
    for batch in stream {
        let processed = f(batch?)?;
        if processed.num_rows() == 0 {
            continue;
        }
        wrote_any = true;
        let w = incremental.get_or_insert_with(|| {
            IncrementalParquetWriter::new(output, processed.schema())
        });
        if w.schema.as_ref() != processed.schema().as_ref() {
            w.finish()?;
            *w = IncrementalParquetWriter::new(output, processed.schema());
        }
        w.write(&processed)?;
    }
    if let Some(mut w) = incremental {
        w.finish()?;
    }
    Ok(wrote_any)
}

struct IncrementalParquetWriter {
    path: PathBuf,
    schema: Arc<Schema>,
    writer: Option<ArrowWriter<File>>,
}

impl IncrementalParquetWriter {
    fn new(path: &Path, schema: Arc<Schema>) -> Self {
        Self {
            path: path.to_path_buf(),
            schema,
            writer: None,
        }
    }

    fn write(&mut self, batch: &RecordBatch) -> Result<(), PipelineError> {
        if self.writer.is_none() {
            let file = File::create(&self.path)?;
            self.writer = Some(ArrowWriter::try_new(
                file,
                self.schema.clone(),
                Some(parquet_writer_props()),
            )?);
        }
        self.writer.as_mut().unwrap().write(batch)?;
        Ok(())
    }

    fn finish(&mut self) -> Result<(), PipelineError> {
        if let Some(w) = self.writer.take() {
            w.close()?;
        }
        Ok(())
    }
}

#[allow(clippy::too_many_arguments)]
fn shard_map_byte_budget_multi<F>(
    files: &[PathBuf],
    op_name: &str,
    prefix: &str,
    max_bytes: usize,
    read_threads: usize,
    write_threads: usize,
    read_chunk_size: usize,
    window_coefficient: f64,
    temp_dir: &Path,
    f: Arc<F>,
) -> Result<FileSet, PipelineError>
where
    F: Fn(RecordBatch) -> Result<RecordBatch, PipelineError> + Send + Sync + 'static,
{
    let chan_cap = channel_capacity(max_bytes, window_coefficient, read_chunk_size);
    let (raw_tx, raw_rx) = bounded::<RecordBatch>(chan_cap);
    let (batch_tx, batch_rx) = bounded::<RecordBatch>(chan_cap);
    let (path_tx, path_rx) = unbounded::<PathBuf>();

    let first_error: Arc<std::sync::Mutex<Option<PipelineError>>> =
        Arc::new(std::sync::Mutex::new(None));
    let shard_counter = Arc::new(AtomicUsize::new(0));

    let worker_threads = read_threads.min(files.len()).max(1);
    let mut worker_handles = Vec::with_capacity(worker_threads);
    for _ in 0..worker_threads {
        let raw_rx = raw_rx.clone();
        let batch_tx = batch_tx.clone();
        let err = first_error.clone();
        let f = Arc::clone(&f);
        worker_handles.push(thread::spawn(move || {
            while let Ok(batch) = raw_rx.recv() {
                let result = f(batch).and_then(|processed| {
                    batch_tx.send(processed).map_err(|_| {
                        PipelineError::Config("shard_map channel closed".into())
                    })
                });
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
    drop(raw_rx);
    drop(batch_tx);

    let mut writer_handles = Vec::with_capacity(write_threads);
    for _ in 0..write_threads {
        let rx = batch_rx.clone();
        let path_tx = path_tx.clone();
        let err = first_error.clone();
        let counter = shard_counter.clone();
        let temp_dir = temp_dir.to_path_buf();
        let prefix = prefix.to_string();

        writer_handles.push(thread::spawn(move || {
            if let Err(e) = byte_budget_writer_loop(
                &rx,
                max_bytes,
                &temp_dir,
                &prefix,
                &path_tx,
                &counter,
            ) {
                let mut lock = err.lock().unwrap();
                if lock.is_none() {
                    *lock = Some(e);
                }
            }
        }));
    }
    drop(batch_rx);

    let n_readers = read_threads.min(files.len()).max(1);
    let file_groups = partition_paths_by_size(files, n_readers)?;

    let mut reader_handles = Vec::with_capacity(n_readers);
    let op_label = op_name.to_string();
    for group in file_groups {
        let tx = raw_tx.clone();
        let err = first_error.clone();
        let op_label = op_label.clone();
        reader_handles.push(thread::spawn(move || {
            let result = (|| -> Result<(), PipelineError> {
                for shard_path in group {
                    let stream = batch_stream::stream_shard_file(&shard_path)?;
                    for batch in stream {
                        tx.send(batch?).map_err(|_| {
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
    drop(raw_tx);
    drop(path_tx);

    join_pipeline_threads(
        op_name,
        reader_handles,
        worker_handles,
        writer_handles,
        &first_error,
    )?;

    collect_sorted_paths(path_rx)
}

#[allow(clippy::too_many_arguments)]
fn shard_map_single_parallel<F>(
    file_path: &Path,
    op_name: &str,
    prefix: &str,
    max_bytes: usize,
    read_threads: usize,
    write_threads: usize,
    read_chunk_size: usize,
    window_coefficient: f64,
    temp_dir: &Path,
    output_mode: OutputMode,
    f: Arc<F>,
) -> Result<FileSet, PipelineError>
where
    F: Fn(RecordBatch) -> Result<RecordBatch, PipelineError> + Send + Sync + 'static,
{
    let chan_cap = channel_capacity(max_bytes, window_coefficient, read_chunk_size);
    let (raw_tx, raw_rx) = bounded::<RecordBatch>(chan_cap);
    let (batch_tx, batch_rx) = bounded::<RecordBatch>(chan_cap);
    let (path_tx, path_rx) = unbounded::<PathBuf>();
    let first_error: Arc<std::sync::Mutex<Option<PipelineError>>> =
        Arc::new(std::sync::Mutex::new(None));
    let shard_counter = Arc::new(AtomicUsize::new(0));
    let worker_threads = read_threads.max(1);

    let mut worker_handles = Vec::with_capacity(worker_threads);
    for _ in 0..worker_threads {
        let raw_rx = raw_rx.clone();
        let batch_tx = batch_tx.clone();
        let err = first_error.clone();
        let f = Arc::clone(&f);
        worker_handles.push(thread::spawn(move || {
            while let Ok(batch) = raw_rx.recv() {
                if let Err(e) = f(batch).and_then(|processed| {
                    batch_tx.send(processed).map_err(|_| {
                        PipelineError::Config("shard_map channel closed".into())
                    })
                }) {
                    let mut lock = err.lock().unwrap();
                    if lock.is_none() {
                        *lock = Some(e);
                    }
                    break;
                }
            }
        }));
    }
    drop(raw_rx);
    drop(batch_tx);

    let layout_out = temp_dir.join(format!("{prefix}_0000.parquet"));
    let mut writer_handles = Vec::with_capacity(write_threads);
    for _ in 0..write_threads {
        let rx = batch_rx.clone();
        let path_tx = path_tx.clone();
        let err = first_error.clone();
        let counter = shard_counter.clone();
        let temp_dir = temp_dir.to_path_buf();
        let prefix = prefix.to_string();
        let layout_out = layout_out.clone();

        writer_handles.push(thread::spawn(move || {
            let result = match output_mode {
                OutputMode::PreserveShardLayout => {
                    layout_writer_loop(&rx, &layout_out, &path_tx)
                }
                OutputMode::ByteBudget => byte_budget_writer_loop(
                    &rx,
                    max_bytes,
                    &temp_dir,
                    &prefix,
                    &path_tx,
                    &counter,
                ),
            };
            if let Err(e) = result {
                let mut lock = err.lock().unwrap();
                if lock.is_none() {
                    *lock = Some(e);
                }
            }
        }));
    }
    drop(batch_rx);

    let path = file_path.to_path_buf();
    let err = first_error.clone();
    let op_label = op_name.to_string();
    let raw_tx_reader = raw_tx.clone();
    let reader = thread::spawn(move || {
        let result = (|| -> Result<(), PipelineError> {
            if batch_stream::is_parquet(&path) {
                let n_groups = batch_stream::parquet_row_group_count(&path)?.max(1);
                let n_readers = read_threads.min(n_groups).max(1);
                for groups in partition_indices(n_groups, n_readers) {
                    for batch in batch_stream::read_parquet_row_groups(&path, &groups)? {
                        raw_tx_reader.send(batch?).map_err(|_| {
                            PipelineError::Config(format!("{op_label} reader channel closed"))
                        })?;
                    }
                }
            } else {
                let opts = batch_stream::CsvReadOptions {
                    batch_size: read_chunk_size,
                    ..Default::default()
                };
                for (start, end) in batch_stream::csv_byte_ranges(&path, read_threads)? {
                    for batch in batch_stream::read_csv_byte_range(
                        &path,
                        Arc::new(Schema::empty()),
                        &opts,
                        start,
                        end,
                        true,
                    )? {
                        raw_tx_reader.send(batch?).map_err(|_| {
                            PipelineError::Config(format!("{op_label} reader channel closed"))
                        })?;
                    }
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
    });
    drop(raw_tx);
    drop(path_tx);

    if reader.join().is_err() {
        let mut lock = first_error.lock().unwrap();
        if lock.is_none() {
            *lock = Some(PipelineError::Operation(format!(
                "{op_name}: reader thread panicked"
            )));
        }
    }
    for h in worker_handles {
        let _ = h.join();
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

    collect_sorted_paths(path_rx)
}

fn layout_writer_loop(
    rx: &Receiver<RecordBatch>,
    out_path: &Path,
    path_tx: &Sender<PathBuf>,
) -> Result<(), PipelineError> {
    let mut incremental: Option<IncrementalParquetWriter> = None;
    loop {
        match rx.recv() {
            Ok(batch) => {
                if batch.num_rows() == 0 {
                    continue;
                }
                let w = incremental.get_or_insert_with(|| {
                    IncrementalParquetWriter::new(out_path, batch.schema())
                });
                if w.schema.as_ref() != batch.schema().as_ref() {
                    w.finish()?;
                    *w = IncrementalParquetWriter::new(out_path, batch.schema());
                }
                w.write(&batch)?;
            }
            Err(_) => {
                if let Some(mut w) = incremental {
                    w.finish()?;
                    path_tx
                        .send(out_path.to_path_buf())
                        .map_err(|_| PipelineError::Config("path channel closed".into()))?;
                }
                return Ok(());
            }
        }
    }
}

fn byte_budget_writer_loop(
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
                    for p in w.flush()? {
                        path_tx
                            .send(p)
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
                for p in w.feed(batch)? {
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

fn join_pipeline_threads(
    op_name: &str,
    reader_handles: Vec<thread::JoinHandle<()>>,
    worker_handles: Vec<thread::JoinHandle<()>>,
    writer_handles: Vec<thread::JoinHandle<()>>,
    first_error: &Arc<std::sync::Mutex<Option<PipelineError>>>,
) -> Result<(), PipelineError> {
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

    for h in worker_handles {
        let _ = h.join();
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
    Ok(())
}

fn collect_sorted_paths(path_rx: Receiver<PathBuf>) -> Result<FileSet, PipelineError> {
    let mut paths: Vec<PathBuf> = path_rx.try_iter().collect();
    paths.sort();
    Ok(if paths.is_empty() {
        FileSet::empty()
    } else {
        FileSet::new(paths)
    })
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
    write_parquet_batches(&path, &schema, batches)?;
    Ok(vec![path])
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::physical::shard::partition_paths;

    #[test]
    fn test_partition_paths_reexported_usage() {
        let files: Vec<PathBuf> = (0..5).map(|i| PathBuf::from(format!("f{i}.csv"))).collect();
        let parts = partition_paths(&files, 2);
        assert_eq!(parts.len(), 2);
    }
}
