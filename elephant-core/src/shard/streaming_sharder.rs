//! Streaming two-phase shard engine (v0.12.0).
//!
//! For stateful operators (dedup / group_by / group_apply / join / sort / union),
//! the streaming LazyFrame is materialized to a temp Parquet via Polars streaming sink
//! (O(1) memory), then sharded by range-slice + LazyFrame scan, each shard writes
//! its result to Parquet on disk, and the merge reads from disk.
//!
//! v0.12.0 disk-based: per-shard results are written to Parquet files instead of
//! held in memory. The merge phase uses scan_parquet + concat for streaming merge.
//! Peak memory is bounded by the largest single shard, not the sum of all shards.
//!
//! **sort correctness**: sort operations skip the parallel shard path entirely
//! and use Polars streaming sort directly (O(1) memory). Per-shard sort + concat
//! does NOT produce a globally sorted result — only partition-ordered shards
//! (ByRange policy) guarantee that, and streaming path cannot enforce that.
//!
//! Pipeline:
//!   LazyFrame
//!     → Phase 1: sink_parquet(temp_file)              // streaming, O(1) memory
//!     → Phase 2: scan_parquet → count → slice → par    // each shard writes parquet
//!     → Phase 3: scan_parquet(shards) → concat → merge // disk-based merge
//!
//! Stateless operators skip this path entirely.

use crate::context::{Context, Dataset};
use crate::memory::{estimate_row_bytes, safe_concurrent_shards};
use elephant_interface::config::Step;
use elephant_interface::error::PipelineError;
use polars::prelude::*;
use rayon::prelude::*;
use std::path::PathBuf;
use std::time::Instant;

/// Execute a stateful step via streaming sink → scan → shard → merge.
///
/// For `sort` operations: skips the parallel shard path and instead
/// performs a single streaming sort on the full dataset (Polars streaming
/// sort is O(1) memory with spill-to-disk). This is necessary because
/// per-shard sort + concat does not preserve global sort order.
///
/// Returns `Err` for stateless ops so the caller falls back to normal execute_step.
pub fn execute_step_streaming(
    step: &Step,
    ctx: &mut Context,
) -> Result<(), PipelineError> {
    let op = step.operation.as_str();

    // Only stateful operators trigger this path
    if !crate::shuffle::requires_shuffle(op) && op != "sort" && op != "union" {
        return Err(PipelineError::Operation("stateless: skip".into()));
    }

    let t0 = Instant::now();

    // ── Phase 1: Stream LazyFrame to temp Parquet (O(1) memory) ──
    let maybe_df = match ctx.last()? {
        Dataset::Lazy(_lf) => None,
        Dataset::Eager(df) => Some(df.clone()),
    };
    if let Some(mut df) = maybe_df {
        return execute_eager_shard(&mut df, step, ctx, op, t0);
    }
    let lf = match ctx.last()? {
        Dataset::Lazy(lf) => lf.clone(),
        _ => unreachable!(),
    };

    // ── sort: direct streaming sort, no parallel shard ──
    if op == "sort" {
        return execute_sort_streaming(lf, step, ctx, t0);
    }

    let temp_dir = std::env::temp_dir().join(format!("elephant_stream_{}", std::process::id()));
    std::fs::create_dir_all(&temp_dir)
        .map_err(|e| PipelineError::Operation(format!("create temp dir: {e}")))?;

    let temp_pq = temp_dir.join("stream_sink.parquet");
    let t_sink = Instant::now();

    // v0.11.3: Parquet 作为中间格式 — 保留列类型、更好压缩、避免 String 编码往返开销
    let pq_path_str = temp_pq.to_string_lossy().to_string();
    lf.clone()
        .with_streaming(true)
        .sink_parquet(&pq_path_str, ParquetWriteOptions::default(), None)
        .map_err(|e| PipelineError::Operation(format!("sink_parquet: {e}")))?;

    let sink_ms = t_sink.elapsed().as_millis();

    // ── Phase 2: Lazy scan → count → parallel per-shard → disk (v0.12.0) ──

    let scan_lf = LazyFrame::scan_parquet(&pq_path_str, Default::default())
    .map_err(|e| PipelineError::Operation(format!("scan_parquet: {e}")))?;

    let total_rows: usize = scan_lf
        .clone()
        .with_streaming(true)
        .select([len()])
        .collect()
        .map_err(PipelineError::Polars)?
        .column("len")
        .and_then(|c| c.get(0))
        .and_then(|v| Ok(v.try_extract::<u32>().ok().map(|n: u32| n as usize)))
        .ok()
        .flatten()
        .unwrap_or(0);

    if total_rows == 0 {
        let _ = std::fs::remove_file(&temp_pq);
        let _ = std::fs::remove_dir(&temp_dir);
        ctx.logger.info(&format!("  streaming sink: 0 rows ({sink_ms}ms sink)"));
        let alias = step.alias.clone().unwrap_or_else(|| "empty".into());
        ctx.store(alias, Dataset::Eager(DataFrame::empty()));
        return Ok(());
    }

    ctx.logger.info(&format!(
        "  streaming sink: {} rows → parquet ({sink_ms}ms sink)",
        total_rows
    ));

    // Estimate row memory for concurrency tuning
    let sample_df = scan_lf
        .clone()
        .slice(0, 100)
        .with_streaming(true)
        .collect()
        .unwrap_or_else(|_| DataFrame::empty());
    let row_bytes = if sample_df.height() > 0 {
        estimate_row_bytes(&sample_df)
    } else {
        256
    };

    let n_shards = rayon::current_num_threads().max(2);
    let rows_per_shard = (total_rows / n_shards).max(100_000);
    let max_concurrent = safe_concurrent_shards(rows_per_shard, row_bytes);

    ctx.logger.debug(&format!(
        "  streaming shard: {n_shards} shards × ~{rows_per_shard} rows, \
         max_concurrent={max_concurrent}, est_row={row_bytes}B"
    ));

    if n_shards <= 1 || total_rows <= 100_000 {
        // Small dataset: execute directly
        let mut mini = ctx.fork_for_shard_lazy(scan_lf.clone())?;
        crate::operations::execute_step(step, &mut mini)?;
        let result = match mini.last()? {
            Dataset::Eager(df) => df.clone(),
            Dataset::Lazy(lf) => lf.clone().with_streaming(true).collect().map_err(PipelineError::Polars)?,
        };
        let alias = step.alias.clone().unwrap_or_else(|| "step_out".into());
        ctx.store(alias, Dataset::Eager(result));
    } else {
        // Parallel per-shard → disk (v0.12.0)
        ctx.logger.info(&format!("  shard: {n_shards} parts → parallel [{op}] (disk)"));

        let t_par = Instant::now();

        let shard_ranges: Vec<(usize, usize, usize)> = (0..n_shards)
            .map(|i| {
                let offset = i * rows_per_shard;
                let len = if i == n_shards - 1 { total_rows - offset } else { rows_per_shard };
                (i, offset, len)
            })
            .collect();

        // Phase 2: each shard executes and writes result to Parquet on disk
        let mut shard_paths: Vec<PathBuf> = Vec::with_capacity(n_shards);
        for batch in shard_ranges.chunks(max_concurrent) {
            let batch_results: Vec<Result<PathBuf, PipelineError>> = batch
                .par_iter()
                .map(|&(shard_idx, offset, len)| {
                    let shard_lf = scan_lf.clone().slice(offset as i64, len as u32);
                    let mut mini = ctx.fork_for_shard_lazy(shard_lf)?;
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

        // Phase 3: merge from disk
        let t_merge = Instant::now();
        let merged = crate::merge::merge_shards_from_parquet(&shard_paths, op, step)?;
        let merge_ms = t_merge.elapsed().as_millis();
        let total_ms = t0.elapsed().as_millis();

        ctx.logger.info(&format!(
            "  merge: → {} rows ({par_ms}ms par / {merge_ms}ms merge / {total_ms}ms total)",
            merged.height()
        ));

        // Cleanup shard temp files
        for p in &shard_paths {
            let _ = std::fs::remove_file(p);
        }

        let alias = step.alias.clone().unwrap_or_else(|| "step_out".into());
        ctx.store(alias, Dataset::Eager(merged));
    }

    let _ = std::fs::remove_file(&temp_pq);
    let _ = std::fs::remove_dir(&temp_dir);

    Ok(())
}

/// Streaming sort: use Polars streaming sort directly (O(1) memory with spill-to-disk).
/// No parallel shard — per-shard sort + concat is NOT globally sorted.
fn execute_sort_streaming(
    lf: LazyFrame,
    step: &Step,
    ctx: &mut Context,
    t0: Instant,
) -> Result<(), PipelineError> {
    let sort_by = step
        .by
        .as_ref()
        .ok_or_else(|| PipelineError::MissingField("sort 操作缺少 by 字段".into()))?;

    let by_column: Vec<String> = sort_by.iter().map(|s| s.column.clone()).collect();
    let descending: Vec<bool> = sort_by
        .iter()
        .map(|s| s.order.as_str() == "desc")
        .collect();

    let t_sort = Instant::now();

    let sorted = lf
        .sort(
            &by_column,
            SortMultipleOptions::default()
                .with_order_descending_multi(descending),
        )
        .with_streaming(true)
        .collect()
        .map_err(PipelineError::Polars)?;

    let sort_ms = t_sort.elapsed().as_millis();
    let total_ms = t0.elapsed().as_millis();

    let result = if let Some(limit) = step.limit {
        sorted.head(Some(limit))
    } else {
        sorted
    };

    ctx.logger.info(&format!(
        "  streaming sort: {} rows → {} rows ({sort_ms}ms sort / {total_ms}ms total)",
        result.height(), result.height()
    ));

    let alias = step.alias.clone().unwrap_or_else(|| "sorted".into());
    ctx.store(alias, Dataset::Eager(result));
    Ok(())
}

/// Execute eager shard pipeline on a DataFrame (shared by streaming and eager paths).
fn execute_eager_shard(
    df: &mut DataFrame,
    step: &Step,
    ctx: &mut Context,
    op: &str,
    t0: Instant,
) -> Result<(), PipelineError> {
    let row_bytes = estimate_row_bytes(df);
    let n_shards = rayon::current_num_threads().max(2);
    let rows_per = (df.height() as usize / n_shards).max(100_000);
    let max_concurrent = safe_concurrent_shards(rows_per, row_bytes);

    let shards = crate::shard::sharder::shard_dataframe(
        df,
        &crate::shard::policy_for(op, step),
        rows_per,
    )?;

    if shards.len() <= 1 {
        let mut mini = ctx.fork_for_shard(df.clone())?;
        crate::operations::execute_step(step, &mut mini)?;
        let result = match mini.last()? {
            Dataset::Eager(df) => df.clone(),
            Dataset::Lazy(lf) => lf.clone().with_streaming(true).collect().map_err(PipelineError::Polars)?,
        };
        let alias = step.alias.clone().unwrap_or_else(|| "step_out".into());
        ctx.store(alias, Dataset::Eager(result));
        return Ok(());
    }

    // v0.12.0 disk-based: write per-shard results to Parquet, merge from disk
    let temp_dir = std::env::temp_dir().join(format!("elephant_eager_{}", std::process::id()));
    std::fs::create_dir_all(&temp_dir)
        .map_err(|e| PipelineError::Operation(format!("create temp dir: {e}")))?;

    ctx.logger.info(&format!(
        "  shard: {} parts → parallel [{}] (disk, max_concurrent={})",
        shards.len(), op, max_concurrent
    ));

    let t_par = Instant::now();

    let mut shard_paths: Vec<PathBuf> = Vec::with_capacity(shards.len());
    for (batch_idx, batch) in shards.chunks(max_concurrent).enumerate() {
        let base_idx = batch_idx * max_concurrent;
        let batch_results: Vec<Result<PathBuf, PipelineError>> = batch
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
        "  merge: → {} rows ({par_ms}ms par / {merge_ms}ms merge / {total_ms}ms total)",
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
