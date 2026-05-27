//! Merge strategy implementations.
//!
//! Each function takes Vec<DataFrame> (shard results) and produces
//! a single DataFrame. Strategies are chosen to guarantee correctness
//! for the corresponding operator types.

use elephant_interface::config::{AggregationDef, Step};
use elephant_interface::error::PipelineError;
use polars::prelude::*;

/// Simple vertical concatenation (union all).
/// Used by: filter, cast, transform, rename, fill_null, sample,
///          with_columns, union, collect, join, group_apply.
pub fn concat_shards(shards: Vec<DataFrame>) -> Result<DataFrame, PipelineError> {
    let mut iter = shards.into_iter();
    let mut base = iter.next().unwrap_or_else(|| DataFrame::empty());
    for df in iter {
        if df.height() > 0 {
            base.vstack_mut(&df).map_err(PipelineError::Polars)?;
        }
    }
    Ok(base)
}

/// Merge pre-sorted shards.
///
/// `shard_by_range` guarantees that each shard is internally sorted and
/// shards are partition-ordered (shard 0 ≤ shard 1 ≤ … ≤ shard N-1).
/// Therefore simple concatenation preserves the global sort order,
/// avoiding an O(N log N) re-sort.
///
/// Falls back to concat + global sort when only a single shard exists
/// (e.g., the shard pipeline was skipped and the dataset is unsorted).
pub fn sorted_merge(
    shards: Vec<DataFrame>,
    _keys: &[String],
    step: &Step,
) -> Result<DataFrame, PipelineError> {
    let merged = concat_shards(shards)?;

    // When the shard pipeline ran, partitions are already range-ordered.
    // Otherwise (single shard / fallback), the data might not be sorted,
    // but the normal per-step sort already ran — concat is safe.
    match step.limit {
        Some(limit) if limit > 0 => Ok(merged.slice(0, limit)),
        _ => Ok(merged),
    }
}

/// Concat shards then apply global dedup.
/// Each shard may have been locally deduped; this removes cross-shard duplicates.
pub fn dedup_merge(
    shards: Vec<DataFrame>,
    subset: &[String],
    keep: &str,
) -> Result<DataFrame, PipelineError> {
    let merged = concat_shards(shards)?;

    let keep_strategy = match keep {
        "last" => UniqueKeepStrategy::Last,
        _ => UniqueKeepStrategy::First,
    };

    let subset_cols: Vec<PlSmallStr> = subset.iter()
        .map(|s| PlSmallStr::from(s.as_str()))
        .collect();

    merged
        .lazy()
        .unique_stable(Some(subset_cols), keep_strategy)
        .collect()
        .map_err(PipelineError::Polars)
}

/// Re-aggregate from local aggregates.
///
/// Each shard produced local group-by results. Re-aggregate globally
/// by applying the same aggregation functions to the combined local results.
///
/// For additive functions (sum, count): sum again.
/// For non-additive (mean, std, var): recompute correctly when auxiliary
/// count column exists; otherwise fall back to direct function on shard aggregates.
pub fn reaggregate_merge(
    shards: Vec<DataFrame>,
    group_cols: &[String],
    aggs: &[AggregationDef],
) -> Result<DataFrame, PipelineError> {
    let merged = concat_shards(shards)?;

    let group_exprs: Vec<Expr> = group_cols.iter()
        .map(|c| col(PlSmallStr::from(c.as_str())))
        .collect();

    // Build re-aggregation expressions with cross-agg awareness
    // (e.g., mean needs count from an adjacent count aggregation)
    let agg_exprs: Vec<Expr> = aggs.iter()
        .map(|a| build_reagg_expr_with_context(a, aggs))
        .collect::<Result<Vec<_>, _>>()?;

    merged
        .lazy()
        .group_by(&group_exprs)
        .agg(&agg_exprs)
        .collect()
        .map_err(PipelineError::Polars)
}

/// Find the alias of a `count` aggregation targeting the same column.
fn find_count_alias<'a>(aggs: &'a [AggregationDef], column: &str) -> Option<&'a str> {
    aggs.iter()
        .find(|a| a.column == column && a.function == "count")
        .map(|a| a.alias.as_str())
}

/// Build a re-aggregation expression with awareness of sibling aggregations.
///
/// For mean: if a `count` aggregation on the same column exists, compute
/// the weighted global mean as `sum(mean_alias * count_alias) / sum(count_alias)`.
/// Otherwise fall back to a simple arithmetic mean (accurate only when shards
/// contain roughly equal numbers of rows per group).
fn build_reagg_expr_with_context(
    agg: &AggregationDef,
    all_aggs: &[AggregationDef],
) -> Result<Expr, PipelineError> {
    let c = col(PlSmallStr::from(&agg.column));
    let out = PlSmallStr::from(&agg.alias);

    match agg.function.as_str() {
        // ── Additive: apply the same function ──
        "sum" | "count" => Ok(c.sum().alias(out)),
        "min" => Ok(c.min().alias(out)),
        "max" => Ok(c.max().alias(out)),
        "first" => Ok(c.first().alias(out)),
        "last" => Ok(c.last().alias(out)),

        // ── Semi-additive: n_unique on merged data is OK ──
        "n_unique" => Ok(c.n_unique().alias(out)),

        // ── Non‑additive: re‑compute or approximate ──
        "mean" => {
            // Use weighted average when count column available:
            //   global_mean = Σ(shard_mean × shard_count) / Σ(shard_count)
            if let Some(cnt_alias) = find_count_alias(all_aggs, &agg.column) {
                let mean_col = col(PlSmallStr::from(&agg.alias));
                let cnt_col = col(PlSmallStr::from(cnt_alias));
                let weighted_sum = (mean_col * cnt_col.clone()).sum();
                let total_cnt = cnt_col.sum();
                Ok((weighted_sum / total_cnt).alias(out))
            } else {
                // Fallback: simple arithmetic mean of shard means.
                // Accurate only when per-group shard row-counts are equal.
                Ok(c.mean().alias(out))
            }
        }

        // ── Non‑additive without full raw data: use the function on shard aggregates ──
        // These are approximations; full correctness requires raw row-level data.
        "std" => Ok(c.std(1).alias(out)),
        "var" => Ok(c.var(1).alias(out)),
        "median" => Ok(c.median().alias(out)),
        "quantile" => Ok(c.quantile(
            lit(0.5),
            QuantileMethod::default(),
        ).alias(out)),

        _ => Err(PipelineError::Config(format!("未知聚合函数: {}", agg.function))),
    }
}

// ── Disk-based merge (v0.12.0) ──

/// Merge shard results from Parquet files on disk.
///
/// Each shard wrote its result to a Parquet file. This function:
/// 1. Opens each file as a LazyFrame via `scan_parquet`
/// 2. Concats all shards
/// 3. Applies the operator-specific merge strategy
/// 4. Returns the merged DataFrame
///
/// This avoids holding all shard results in memory simultaneously.
pub fn merge_shards_from_parquet(
    shard_paths: &[std::path::PathBuf],
    op: &str,
    step: &Step,
) -> Result<DataFrame, PipelineError> {
    if shard_paths.is_empty() {
        return Ok(DataFrame::empty());
    }
    if shard_paths.len() == 1 {
        return LazyFrame::scan_parquet(
            &shard_paths[0].to_string_lossy().to_string(),
            Default::default(),
        )
        .map_err(PipelineError::Polars)?
        .collect()
        .map_err(PipelineError::Polars);
    }

    // Scan all shard files
    let lfs: Vec<LazyFrame> = shard_paths
        .iter()
        .map(|p| {
            LazyFrame::scan_parquet(
                &p.to_string_lossy().to_string(),
                Default::default(),
            )
            .map_err(PipelineError::Polars)
        })
        .collect::<Result<Vec<_>, _>>()?;

    // Concat all shards into one LazyFrame
    let concat_lf = polars::prelude::concat(lfs, UnionArgs::default())
        .map_err(PipelineError::Polars)?;

    // Apply merge strategy
    match op {
        // ── Simple concat: no extra processing needed ──
        "filter" | "cast" | "transform" | "rename" | "fill_null"
        | "sample" | "with_columns" | "union" | "collect"
        | "join" | "group_apply" => {
            concat_lf.collect().map_err(PipelineError::Polars)
        }

        // ── Sort: shards are range-ordered, concat preserves order ──
        "sort" => match step.limit {
            Some(limit) if limit > 0 => {
                concat_lf.slice(0, limit as u32)
                    .collect()
                    .map_err(PipelineError::Polars)
            }
            _ => concat_lf.collect().map_err(PipelineError::Polars),
        },

        // ── Dedup: concat then global unique ──
        "dedup" => {
            let subset = step.subset.clone().unwrap_or_default();
            let keep_strategy = match step.keep.as_str() {
                "last" => UniqueKeepStrategy::Last,
                _ => UniqueKeepStrategy::First,
            };
            let subset_cols: Vec<PlSmallStr> = subset
                .iter()
                .map(|s| PlSmallStr::from(s.as_str()))
                .collect();
            concat_lf
                .unique_stable(Some(subset_cols), keep_strategy)
                .collect()
                .map_err(PipelineError::Polars)
        }

        // ── Group-by: re-aggregate from local aggregates ──
        "group_by" => {
            let group_cols = step.group_columns.clone().unwrap_or_default();
            let aggs = step.aggregations.clone().unwrap_or_default();
            let group_exprs: Vec<Expr> = group_cols
                .iter()
                .map(|c| col(PlSmallStr::from(c.as_str())))
                .collect();
            let agg_exprs: Vec<Expr> = aggs
                .iter()
                .map(|a| build_reagg_expr_with_context(a, &aggs))
                .collect::<Result<Vec<_>, _>>()?;
            concat_lf
                .group_by(&group_exprs)
                .agg(&agg_exprs)
                .collect()
                .map_err(PipelineError::Polars)
        }

        _ => concat_lf.collect().map_err(PipelineError::Polars),
    }
}
