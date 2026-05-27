//! Unified execution engine — automatic shard, optional shuffle, parallel exec, merge.
//!
//! Two execution paths:
//!   - **Streaming** (stateful ops): LazyFrame → sink_parquet → scan_parquet → parallel → merge
//!   - **Eager** (fallback): DataFrame → shuffle → shard → disk → scan → merge
//!
//! Falls back to normal per-step execution for:
//!   - I/O ops (read/write/collect)
//!   - Stateless ops (filter/cast/transform/...)
//!   - Small datasets / single shard
//!
//! v0.12.0: Disk-based shard execution — per-shard results written to Parquet
//! files. Merge reads from disk via scan_parquet + concat, keeping peak memory
//! bounded by the largest single shard instead of the sum of all shards.
//! v0.11.1: Added memory-aware concurrency cap.

pub mod sharder;
pub mod streaming_sharder;

use crate::context::{Context, Dataset};
use crate::memory::{check_memory_for_collect, estimate_row_bytes, safe_concurrent_shards};
use elephant_interface::config::Step;
use elephant_interface::error::PipelineError;
use polars::prelude::{DataFrame, IntoLazy, ParquetWriteOptions};
use rayon::prelude::*;
use std::time::Instant;

// ── Policy & dispatch ──

#[derive(Debug, Clone)]
pub enum ShardPolicy { ByFile, ByRow, ByHash(Vec<String>), ByRange(Vec<String>) }

pub fn policy_for(op: &str, step: &Step) -> ShardPolicy {
    match op {
        "read" | "collect" | "union" => ShardPolicy::ByFile,
        "dedup" => keys_or_row(step.subset.clone()),
        "group_by" | "group_apply" => keys_or_row(step.group_columns.clone()),
        "join" => keys_or_row(step.on.clone().or_else(|| step.left_on.clone())),
        "sort" => {
            let keys: Vec<String> = step.by.as_ref()
                .map(|v| v.iter().map(|s| s.column.clone()).collect()).unwrap_or_default();
            if keys.is_empty() { ShardPolicy::ByRow } else { ShardPolicy::ByRange(keys) }
        }
        _ => ShardPolicy::ByRow,
    }
}

fn keys_or_row(k: Option<Vec<String>>) -> ShardPolicy {
    match k { Some(ks) if !ks.is_empty() => ShardPolicy::ByHash(ks), _ => ShardPolicy::ByRow }
}

// ── Thresholds ──

const MIN_ROWS_PER_SHARD: usize = 100_000;
fn shard_count() -> usize { rayon::current_num_threads().max(2) }

// ── Public entry ──

/// Execute a single step with the full shard→shuffle→merge pipeline.
/// Best-effort: any failure falls back to normal `operations::execute_step`.
pub fn execute_step_sharded(step: &Step, ctx: &mut Context) -> Result<(), PipelineError> {
    let op = step.operation.as_str();

    // I/O ops: skip the pipeline
    if op == "read" || op == "write" || op == "collect" {
        return crate::operations::execute_step(step, ctx);
    }

    // Phase 1: try streaming two-phase shard (works with LazyFrame)
    match streaming_sharder::execute_step_streaming(step, ctx) {
        Ok(()) => return Ok(()),
        Err(e) => ctx.logger.debug(&format!("  streaming shard: skip ({e})")),
    }

    // Phase 2: try eager shard pipeline (DataFrame only, fallback)
    match try_shard_pipeline(step, ctx, op) {
        Ok(()) => Ok(()),
        Err(e) => {
            ctx.logger.debug(&format!("  eager shard: fallback ({e})"));
            // Before falling back to full collect, check memory budget
            if let Ok(ds) = ctx.last() {
                match ds {
                    Dataset::Lazy(lf) => {
                        let sample = lf.clone().slice(0, 1000).with_streaming(true).collect();
                        if let Ok(ref sample_df) = sample {
                            if sample_df.height() > 0 {
                                let row_bytes = estimate_row_bytes(sample_df);
                                let total_rows_hint = match lf.clone()
                                    .with_streaming(true)
                                    .select([polars::prelude::len()])
                                    .collect()
                                {
                                    Ok(cnt_df) => cnt_df.column("len")
                                        .and_then(|c| c.get(0))
                                        .and_then(|v| Ok(v.try_extract::<u32>().ok()))
                                        .ok().flatten()
                                        .map(|n: u32| n as usize)
                                        .unwrap_or(0),
                                    Err(_) => 0,
                                };
                                if total_rows_hint > 0 {
                                    check_memory_for_collect(total_rows_hint, row_bytes)?;
                                }
                            }
                        }
                    }
                    Dataset::Eager(df) => {
                        let row_bytes = estimate_row_bytes(df);
                        check_memory_for_collect(df.height(), row_bytes)?;
                    }
                }
            }
            crate::operations::execute_step(step, ctx)
        }
    }
}

// ── Core pipeline ──

fn try_shard_pipeline(step: &Step, ctx: &mut Context, op: &str) -> Result<(), PipelineError> {
    let t0 = Instant::now();

    let df = match ctx.last() {
        Ok(Dataset::Eager(df)) => df.clone(),
        Ok(Dataset::Lazy(_)) => return Err(PipelineError::Operation("Lazy: skip".into())),
        Err(_) => return Err(PipelineError::Operation("no-data: skip".into())),
    };

    if df.height() == 0 || df.width() == 0 {
        ctx.store(step.alias.clone().unwrap_or_else(|| "empty".into()), Dataset::Eager(df));
        return Ok(());
    }

    if crate::shuffle::requires_shuffle(op) {
        let keys = crate::shuffle::shuffle_keys(op, step);
        if !keys.is_empty() {
            let n = shard_count();
            let t_s = Instant::now();
            let partitions = crate::shuffle::shuffle_dataframe(&df, &keys, n)?;
            if partitions.len() > 1 {
                ctx.logger.info(&format!(
                    "  shuffle: {}→{} partitions ({:.0}ms)",
                    df.height(), partitions.len(),
                    t_s.elapsed().as_millis()
                ));
                return finalize_shards(partitions, step, ctx, op, t0);
            }
        }
    }

    let n = shard_count();
    if (df.height() as usize) < MIN_ROWS_PER_SHARD * n {
        return Err(PipelineError::Operation("small: skip".into()));
    }

    let rows_per = (df.height() as usize / n).max(MIN_ROWS_PER_SHARD);
    let shards = sharder::shard_dataframe(&df, &policy_for(op, step), rows_per)?;
    if shards.len() <= 1 {
        return Err(PipelineError::Operation("single-shard: skip".into()));
    }

    finalize_shards(shards, step, ctx, op, t0)
}

/// Shared tail: parallel execution + merge, disk-based (v0.12.0).
///
/// Each shard result is written to a Parquet temp file instead of held in memory.
/// The merge phase scans all shard files from disk.
fn finalize_shards(
    shards: Vec<DataFrame>,
    step: &Step,
    ctx: &mut Context,
    op: &str,
    t0: Instant,
) -> Result<(), PipelineError> {
    let n = shards.len();
    let row_bytes = estimate_row_bytes(&shards[0]);
    let rows_per = shards[0].height();
    let max_concurrent = safe_concurrent_shards(rows_per as usize, row_bytes);

    // Create temp directory for shard files
    let temp_dir = std::env::temp_dir().join(format!("elephant_eager_shard_{}", std::process::id()));
    std::fs::create_dir_all(&temp_dir)
        .map_err(|e| PipelineError::Operation(format!("create temp dir: {e}")))?;

    ctx.logger.info(&format!(
        "  shard: {n} parts → parallel [{op}] (disk, max_concurrent={max_concurrent})"
    ));

    let t_par = Instant::now();

    let mut shard_paths: Vec<std::path::PathBuf> = Vec::with_capacity(n);
    for (batch_idx, batch) in shards.chunks(max_concurrent).enumerate() {
        let base_idx = batch_idx * max_concurrent;
        let batch_results: Vec<Result<std::path::PathBuf, PipelineError>> = batch
            .par_iter()
            .enumerate()
            .map(|(i, part)| {
                let shard_idx = base_idx + i;
                let mut mini = ctx.fork_for_shard(part.clone())?;
                crate::operations::execute_step(step, &mut mini)?;

                let shard_path =
                    temp_dir.join(format!("shard_{:03}.parquet", shard_idx));
                let pq_path_str = shard_path.to_string_lossy().to_string();
                match mini.last()? {
                    Dataset::Eager(df) => {
                        df.clone()
                            .lazy()
                            .with_streaming(true)
                            .sink_parquet(
                                &pq_path_str,
                                ParquetWriteOptions::default(),
                                None,
                            )
                            .map_err(PipelineError::Polars)?;
                    }
                    Dataset::Lazy(lf) => {
                        lf.clone()
                            .with_streaming(true)
                            .sink_parquet(
                                &pq_path_str,
                                ParquetWriteOptions::default(),
                                None,
                            )
                            .map_err(PipelineError::Polars)?;
                    }
                }
                Ok(shard_path)
            })
            .collect();
        for r in batch_results {
            shard_paths.push(r?);
        }
    }
    let par_ms = t_par.elapsed().as_millis();

    let t_merge = Instant::now();
    let merged = crate::merge::merge_shards_from_parquet(&shard_paths, op, step)?;
    let merge_ms = t_merge.elapsed().as_millis();
    let total_ms = t0.elapsed().as_millis();

    ctx.logger.info(&format!(
        "  merge: {n} shards → {} rows ({par_ms:.0}ms par / {merge_ms:.0}ms merge / {total_ms:.0}ms total)",
        merged.height()
    ));

    // Cleanup
    for p in &shard_paths {
        let _ = std::fs::remove_file(p);
    }
    let _ = std::fs::remove_dir(&temp_dir);

    let alias = step.alias.clone().unwrap_or_else(|| "step_out".into());
    ctx.store(alias, Dataset::Eager(merged));
    Ok(())
}
