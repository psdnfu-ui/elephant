//! Shuffle engine — hash-based data redistribution (aligned with Spark Hash Shuffle).
//!
//! Guarantees that rows with the same key value end up in the same partition.
//! Required before stateful operators: dedup, group_by, group_apply, join.
//!
//! Integration point: called by the shard engine before executing stateful ops.
//! Stateless ops (filter, cast, transform, etc.) skip shuffle entirely.

pub mod shuffler;

use elephant_interface::error::PipelineError;
use polars::prelude::DataFrame;

/// Operators that MUST shuffle before execution to guarantee correctness.
pub fn requires_shuffle(op: &str) -> bool {
    matches!(op, "dedup" | "group_by" | "group_apply" | "join")
}

/// Extract shuffle key columns from a Step configuration.
pub fn shuffle_keys(op: &str, step: &elephant_interface::config::Step) -> Vec<String> {
    match op {
        "dedup" => step.subset.clone().unwrap_or_default(),
        "group_by" | "group_apply" => step.group_columns.clone().unwrap_or_default(),
        "join" => step.on.clone()
            .or_else(|| step.left_on.clone())
            .unwrap_or_default(),
        _ => vec![],
    }
}

/// Perform hash shuffle on a DataFrame.
/// Returns partitioned DataFrames where same-key rows land in the same shard.
pub fn shuffle_dataframe(
    df: &DataFrame,
    keys: &[String],
    num_partitions: usize,
) -> Result<Vec<DataFrame>, PipelineError> {
    shuffler::shuffle_by_keys(df, keys, num_partitions)
}
