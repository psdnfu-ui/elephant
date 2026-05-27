//! Sharder: split a DataFrame into multiple smaller DataFrames based on policy.

use elephant_interface::error::PipelineError;
use polars::prelude::*;
use std::hash::{Hash, Hasher};

use super::ShardPolicy;

/// Split the current dataset into shards according to the policy.
/// Returns Vec<DataFrame> — each shard is a concrete DataFrame ready for processing.
pub fn shard_dataframe(
    df: &DataFrame,
    policy: &ShardPolicy,
    target_rows: usize,
) -> Result<Vec<DataFrame>, PipelineError> {

    let total_rows = df.height();
    if (total_rows as usize) <= target_rows {
        return Ok(vec![df.clone()]);
    }

    let n_shards = ((total_rows as usize + target_rows - 1) / target_rows).min(64); // cap at 64 shards
    let rows_per_shard = (total_rows as usize / n_shards).max(1);

    let shards = match policy {
        ShardPolicy::ByFile | ShardPolicy::ByRow => {
            shard_by_row(&df, n_shards, rows_per_shard)
        }
        ShardPolicy::ByHash(keys) => {
            shard_by_hash(&df, keys, n_shards)
        }
        ShardPolicy::ByRange(keys) => {
            shard_by_range(&df, keys, n_shards, rows_per_shard)
        }
    };

    Ok(shards)
}

/// Split DataFrame into N roughly equal row-based shards.
fn shard_by_row(df: &DataFrame, n: usize, rows_per: usize) -> Vec<DataFrame> {
    let mut shards = Vec::with_capacity(n);
    let total = df.height() as usize;
    let mut offset = 0usize;

    while offset < total {
        let len = (rows_per).min(total - offset);
        shards.push(df.slice(offset as i64, len));
        offset += len;
    }
    shards
}

/// Split DataFrame by hash of key columns. Same key → same shard.
/// Uses AnyValue::hash (zero-alloc) and index-based take (single pass).
fn shard_by_hash(df: &DataFrame, keys: &[String], n: usize) -> Vec<DataFrame> {
    let n_rows = df.height() as usize;

    // Collect column references once
    let columns: Vec<&Column> = keys.iter()
        .filter_map(|key| df.column(key.as_str()).ok())
        .collect();

    // Single-pass hash → bucket index
    let mut buckets: Vec<Vec<usize>> = (0..n).map(|_| Vec::new()).collect();
    for row in 0..n_rows {
        let mut h: u64 = 0;
        for col in &columns {
            let val = col.get(row).unwrap_or(AnyValue::Null);
            h = h.wrapping_mul(31).wrapping_add(hash_anyvalue(&val));
        }
        let bucket = (h as usize) % n;
        buckets[bucket].push(row);
    }

    // Build shards from index buckets via take
    buckets.into_iter().map(|indices| {
        if indices.is_empty() {
            df.slice(0, 0)
        } else {
            let idx_vals: Vec<u32> = indices.into_iter().map(|i| i as u32).collect();
            let idx = UInt32Chunked::from_slice(PlSmallStr::from("_idx"), &idx_vals);
            df.take(&idx).unwrap_or_else(|_| df.slice(0, 0))
        }
    }).collect()
}

/// Split DataFrame by sort column ranges for parallel sort + merge.
fn shard_by_range(df: &DataFrame, keys: &[String], n: usize, rows_per: usize) -> Vec<DataFrame> {
    // Sort first, then split by row (simplified range shard)
    // In production: compute percentiles for true range partitioning
    let sorted = if let Some(first_key) = keys.first() {
        df.clone().lazy()
            .sort([first_key.as_str()], Default::default())
            .collect()
            .unwrap_or_else(|_| df.clone())
    } else {
        df.clone()
    };

    shard_by_row(&sorted, n, rows_per)
}

fn hash_anyvalue(val: &AnyValue) -> u64 {
    let mut h = std::collections::hash_map::DefaultHasher::new();
    val.hash(&mut h);
    h.finish()
}
