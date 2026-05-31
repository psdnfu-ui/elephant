//! Path A：co-located 分片对 join（同 shard_key、分片数对齐）。

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::thread;

use arrow::record_batch::RecordBatch;
use elephant_common::error::PipelineError;
use elephant_common::FileSet;
use elephant_storage::batch_stream;

use crate::physical::operations::join::kernel::{self, build_hash_map};
use crate::physical::shard::ShardPipelineParams;

pub fn join_co_located(
    left_files: &[PathBuf],
    right_files: &[PathBuf],
    params: &ShardPipelineParams,
    join_col: &str,
    how: &str,
    suffix: &str,
) -> Result<FileSet, PipelineError> {
    if left_files.is_empty() || right_files.is_empty() {
        return Ok(FileSet::empty());
    }

    let n_pairs = left_files.len().min(right_files.len());
    let n_workers = params.effective_workers(n_pairs);
    let next_idx = Arc::new(AtomicUsize::new(0));
    let results: Arc<std::sync::Mutex<Vec<(usize, PathBuf)>>> =
        Arc::new(std::sync::Mutex::new(Vec::new()));
    let first_error: Arc<std::sync::Mutex<Option<PipelineError>>> =
        Arc::new(std::sync::Mutex::new(None));

    let join_col = join_col.to_string();
    let how = how.to_string();
    let suffix = suffix.to_string();
    let temp_dir = params.temp_dir.clone();
    let prefix = params.prefix.clone();

    let mut handles = Vec::with_capacity(n_workers);
    for _ in 0..n_workers {
        let next_idx = Arc::clone(&next_idx);
        let results = Arc::clone(&results);
        let err = Arc::clone(&first_error);
        let left_files: Vec<PathBuf> = left_files.to_vec();
        let right_files: Vec<PathBuf> = right_files.to_vec();
        let temp_dir = temp_dir.clone();
        let prefix = prefix.clone();
        let join_col = join_col.clone();
        let how = how.clone();
        let suffix = suffix.clone();

        handles.push(thread::spawn(move || {
            loop {
                if err.lock().unwrap().is_some() {
                    break;
                }
                let i = next_idx.fetch_add(1, Ordering::Relaxed);
                if i >= n_pairs {
                    break;
                }
                let out_path = temp_dir.join(format!("{prefix}_{i:04}.parquet"));
                match map_join_pair_to_path(
                    &left_files[i],
                    &right_files[i],
                    &out_path,
                    &join_col,
                    &how,
                    &suffix,
                ) {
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
        }));
    }

    for h in handles {
        if h.join().is_err() {
            let mut lock = first_error.lock().unwrap();
            if lock.is_none() {
                *lock = Some(PipelineError::Operation(
                    "join: co_located worker panicked".into(),
                ));
            }
        }
    }

    if let Some(e) = first_error.lock().unwrap().take() {
        return Err(e);
    }

    let mut paths: Vec<(usize, PathBuf)> = results.lock().unwrap().drain(..).collect();
    paths.sort_by_key(|(i, _)| *i);
    let out: Vec<PathBuf> = paths.into_iter().map(|(_, p)| p).collect();
    if out.is_empty() {
        return Ok(FileSet::empty());
    }
    Ok(FileSet::new_sharded(out, vec![join_col]))
}

fn map_join_pair_to_path(
    left: &Path,
    right: &Path,
    output: &Path,
    join_col: &str,
    how: &str,
    suffix: &str,
) -> Result<bool, PipelineError> {
    let mut right_batches: Vec<RecordBatch> = Vec::new();
    let right_stream = batch_stream::stream_shard_file(right)?;
    for batch in right_stream {
        right_batches.push(batch?);
    }
    if right_batches.is_empty() {
        return Ok(false);
    }
    let right_flat = kernel::flatten_batches(&right_batches)?;
    let rc = right_flat
        .schema()
        .index_of(join_col)
        .map_err(|_| PipelineError::Config(format!("右表列 '{join_col}' 不存在")))?;
    let rmap = build_hash_map(&right_flat, rc);

    let mut out_batches: Vec<RecordBatch> = Vec::new();
    let stream = batch_stream::stream_shard_file(left)?;
    for batch in stream {
        let batch = batch?;
        if batch.num_rows() == 0 {
            continue;
        }
        let lc = batch
            .schema()
            .index_of(join_col)
            .map_err(|_| PipelineError::Config(format!("左表列 '{join_col}' 不存在")))?;
        let joined = kernel::join_batch(&batch, lc, &right_flat, rc, &rmap, how, suffix)?;
        if joined.num_rows() > 0 {
            out_batches.push(joined);
        }
    }

    if out_batches.is_empty() {
        return Ok(false);
    }

    let merged = if out_batches.len() == 1 {
        out_batches.into_iter().next().unwrap()
    } else {
        kernel::flatten_batches(&out_batches)?
    };
    elephant_common::write_parquet_batches(output, &merged.schema(), &[merged])?;
    Ok(true)
}
