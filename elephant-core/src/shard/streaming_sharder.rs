//! Streaming two-phase shard engine (v0.10.0).
//!
//! For stateful operators (dedup / group_by / group_apply / join / sort / union),
//! the streaming LazyFrame is materialized to a temp CSV via Polars streaming sink
//! (O(1) memory), then sharded by row, processed in parallel, and merged.
//!
//! Pipeline:
//!   LazyFrame
//!     → Phase 1: sink_csv(temp_file)              // streaming, O(1) memory
//!     → Phase 2: scan_csv → shard → parallel exec  // rayon per shard
//!     → Phase 3: merge_shards                      // existing merge engine
//!
//! Stateless operators skip this path entirely.

use crate::context::{Context, Dataset};
use elephant_interface::config::Step;
use elephant_interface::error::PipelineError;
use polars::prelude::*;
use rayon::prelude::*;
use std::time::Instant;

/// Execute a stateful step via streaming sink → scan → shard → merge.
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

    // ── Phase 1: Stream LazyFrame to temp CSV (O(1) memory) ──
    let maybe_df = match ctx.last()? {
        Dataset::Lazy(_lf) => None,
        Dataset::Eager(df) => Some(df.clone()),
    };
    if let Some(mut df) = maybe_df {
        return execute_eager_shard(&mut df, step, ctx, op, t0);
    }
    // At this point it must be Lazy
    let lf = match ctx.last()? {
        Dataset::Lazy(lf) => lf.clone(),
        _ => unreachable!(),
    };

    let temp_dir = std::env::temp_dir().join(format!("elephant_stream_{}", std::process::id()));
    std::fs::create_dir_all(&temp_dir)
        .map_err(|e| PipelineError::Operation(format!("create temp dir: {e}")))?;

    let temp_csv = temp_dir.join("stream_sink.csv");
    let t_sink = Instant::now();

    let sink_opts = CsvWriterOptions {
        include_header: true,
        ..Default::default()
    };
    lf.clone()
        .with_streaming(true)
        .sink_csv(temp_csv.to_string_lossy().to_string(), sink_opts, None)
        .map_err(|e| PipelineError::Operation(format!("sink_csv: {e}")))?;

    let sink_ms = t_sink.elapsed().as_millis();

    // ── Phase 2: Scan back and shard ──
    let mut df = CsvReadOptions::default()
        .try_into_reader_with_file_path(Some(temp_csv.clone()))
        .map_err(|e| PipelineError::Operation(format!("read csv: {e}")))?
        .finish()
        .map_err(PipelineError::Polars)?;

    // Cleanup temp file
    let _ = std::fs::remove_file(&temp_csv);
    let _ = std::fs::remove_dir(&temp_dir);

    if df.height() == 0 || df.width() == 0 {
        ctx.logger.info(&format!("  streaming sink: 0 rows ({sink_ms}ms sink)"));
        let alias = step.alias.clone().unwrap_or_else(|| "empty".into());
        ctx.store(alias, Dataset::Eager(df));
        return Ok(());
    }

    ctx.logger.info(&format!(
        "  streaming sink: {} rows ({sink_ms}ms sink)",
        df.height()
    ));

    execute_eager_shard(&mut df, step, ctx, op, t0)
}

/// Execute eager shard pipeline on a DataFrame (shared by streaming and eager paths).
fn execute_eager_shard(
    df: &mut DataFrame,
    step: &Step,
    ctx: &mut Context,
    op: &str,
    t0: Instant,
) -> Result<(), PipelineError> {
    let n_shards = rayon::current_num_threads().max(2);
    let rows_per = (df.height() as usize / n_shards).max(100_000);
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
            Dataset::Lazy(lf) => lf.clone().collect().map_err(PipelineError::Polars)?,
        };
        let alias = step.alias.clone().unwrap_or_else(|| "step_out".into());
        ctx.store(alias, Dataset::Eager(result));
        return Ok(());
    }

    ctx.logger.info(&format!("  shard: {} parts → parallel [{}]", shards.len(), op));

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
        "  merge: → {} rows ({par_ms}ms par / {merge_ms}ms merge / {total_ms}ms total)",
        merged.height()
    ));

    let alias = step.alias.clone().unwrap_or_else(|| "step_out".into());
    ctx.store(alias, Dataset::Eager(merged));
    Ok(())
}
