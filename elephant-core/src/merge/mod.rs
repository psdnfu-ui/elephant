//! Merge engine — combine shard results back into a single DataFrame.
//!
//! Four merge strategies covering all 16 operators:
//! | Strategy       | Operators                                        |
//! |----------------|--------------------------------------------------|
//! | Concat         | filter, cast, transform, rename, fill_null,       |
//! |                | sample, with_columns, union, collect, join,      |
//! |                | group_apply                                       |
//! | SortedMerge    | sort (multi-way merge preserving global order)    |
//! | ReAggregate    | group_by, group_apply (local agg → global re-agg) |
//! | ConcatDedup    | dedup (concat then global dedup)                 |
//!
//! All strategies are lazy-compatible and streaming-friendly.

pub mod merger;

use elephant_interface::config::Step;
use elephant_interface::error::PipelineError;
use polars::prelude::DataFrame;

/// Unified entry point: dispatches to the correct merge strategy.
pub fn merge_shards(
    mut shards: Vec<DataFrame>,
    op: &str,
    step: &Step,
) -> Result<DataFrame, PipelineError> {
    if shards.is_empty() {
        return Ok(DataFrame::empty());
    }
    if shards.len() == 1 {
        return Ok(shards.remove(0));
    }

    match op {
        // ── Stateless row-wise operators: simple concat ──
        "filter" | "cast" | "transform" | "rename" | "fill_null"
        | "sample" | "with_columns" | "union" | "collect"
        | "join" | "group_apply" => {
            merger::concat_shards(shards)
        }

        // ── Sort: multi-way sorted merge ──
        "sort" => {
            let keys: Vec<String> = step.by.as_ref()
                .map(|v| v.iter().map(|s| s.column.clone()).collect())
                .unwrap_or_default();
            merger::sorted_merge(shards, &keys, step)
        }

        // ── Dedup: concat then global dedup ──
        "dedup" => {
            let subset = step.subset.clone().unwrap_or_default();
            merger::dedup_merge(shards, &subset, &step.keep)
        }

        // ── Group-by: re-aggregate from local aggregates ──
        "group_by" => {
            let group_cols = step.group_columns.clone().unwrap_or_default();
            let aggs = step.aggregations.clone().unwrap_or_default();
            merger::reaggregate_merge(shards, &group_cols, &aggs)
        }

        // ── Fallback ──
        _ => merger::concat_shards(shards),
    }
}

/// Disk-based merge: read shard results from Parquet files and merge.
pub use merger::merge_shards_from_parquet;
