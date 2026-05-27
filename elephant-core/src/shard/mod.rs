//! Unified execution engine — automatic shard, optional shuffle, parallel exec, merge.
//!
//! Two execution paths:
//!   - **Streaming** (stateful ops): LazyFrame → sink_parquet shards → parallel scan → merge
//!   - **Eager** (fallback): DataFrame → shuffle → shard → parallel → merge
//!
//! Falls back to normal per-step execution for:
//!   - I/O ops (read/write/collect)
//!   - Stateless ops (filter/cast/transform/...)
//!   - Small datasets / single shard

pub mod sharder;
pub mod streaming_sharder;

use crate::context::{Context, Dataset};
use elephant_interface::config::Step;
use elephant_interface::error::PipelineError;
use polars::prelude::DataFrame;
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
            crate::operations::execute_step(step, ctx)
        }
    }
}

// ── Core pipeline ──

fn try_shard_pipeline(step: &Step, ctx: &mut Context, op: &str) -> Result<(), PipelineError> {
    let t0 = Instant::now();

    // 1. Get DataFrame (bail if Lazy / empty)
    let df = match ctx.last() {
        Ok(Dataset::Eager(df)) => df.clone(),
        Ok(Dataset::Lazy(_)) => return Err(PipelineError::Operation("Lazy: skip".into())),
        Err(_) => return Err(PipelineError::Operation("no-data: skip".into())),
    };

    // Bail on empty (e.g., filter removed everything)
    if df.height() == 0 || df.width() == 0 {
        ctx.store(step.alias.clone().unwrap_or_else(|| "empty".into()), Dataset::Eager(df));
        return Ok(());
    }

    // 2. Shuffle — only for stateful operators with keys
    //    Guarantees same-key rows co-locate before sharding.
    if crate::shuffle::requires_shuffle(op) {
        let keys = crate::shuffle::shuffle_keys(op, step);
        if !keys.is_empty() {
            let n = shard_count();
            let t_s = Instant::now();
            let partitions = crate::shuffle::shuffle_dataframe(&df, &keys, n)?;
            if partitions.len() > 1 {
                // Concat shuffled partitions back (they are now key-aligned)
                // Each partition becomes a candidate shard.
                ctx.logger.info(&format!(
                    "  shuffle: {}→{} partitions ({:.0}ms)",
                    df.height(), partitions.len(),
                    t_s.elapsed().as_millis()
                ));
                // Use shuffled partitions directly as shards
                return finalize_shards(partitions, step, ctx, op, t0);
            }
        }
    }

    // 3. Shard — skip if too small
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

/// Shared tail: parallel execution + merge, used for both direct shards and shuffle partitions.
fn finalize_shards(
    shards: Vec<DataFrame>,
    step: &Step,
    ctx: &mut Context,
    op: &str,
    t0: Instant,
) -> Result<(), PipelineError> {
    let n = shards.len();
    ctx.logger.info(&format!("  shard: {n} parts → parallel [{op}]"));

    let t_par = Instant::now();
    let results: Vec<Result<DataFrame, PipelineError>> = shards
        .into_par_iter()
        .map(|part| {
            let mut mini = ctx.fork_for_shard(part)?;
            crate::operations::execute_step(step, &mut mini)?;
            match mini.last()? {
                Dataset::Eager(df) => Ok(df.clone()),
                Dataset::Lazy(lf) => lf.clone().collect().map_err(PipelineError::Polars),
            }
        })
        .collect();
    let par_ms = t_par.elapsed().as_millis();

    let mut dfs = Vec::with_capacity(results.len());
    for r in results { dfs.push(r?); }

    let t_merge = Instant::now();
    let merged = crate::merge::merge_shards(dfs, op, step)?;
    let merge_ms = t_merge.elapsed().as_millis();
    let total_ms = t0.elapsed().as_millis();

    ctx.logger.info(&format!(
        "  merge: {n} shards → {} rows ({:.0}ms par / {:.0}ms merge / {:.0}ms total)",
        merged.height(), par_ms, merge_ms, total_ms
    ));

    let alias = step.alias.clone().unwrap_or_else(|| "step_out".into());
    ctx.store(alias, Dataset::Eager(merged));
    Ok(())
}
