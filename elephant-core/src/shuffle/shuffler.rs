//! Hash shuffler — redistribute rows by key hash (memory-only, Spark-aligned).
//!
//! Algorithm:
//!   1. Compute a combined hash for each row across all key columns (using AnyValue::hash, zero-alloc).
//!   2. Assign each row to a partition: partition = hash % num_partitions.
//!   3. Collect row indices per partition in a single O(R) pass.
//!   4. Use DataFrame::take() per partition for O(R_total) extraction.
//!
//! Complexity: O(R × K + R) where R = rows, K = key columns.
//! Avoids per-row string allocation (`format!("{}")`) and per-partition full-scan mask building.
//! All in-memory, compatible with Rayon and Polars lazy/streaming.

use elephant_interface::error::PipelineError;
use polars::prelude::*;
use std::hash::{Hash, Hasher};

/// Hash-shuffle a DataFrame into `num_partitions` partitions.
///
/// Guarantee: rows with identical values across all key columns
/// will always land in the same partition.
pub fn shuffle_by_keys(
    df: &DataFrame,
    keys: &[String],
    num_partitions: usize,
) -> Result<Vec<DataFrame>, PipelineError> {
    if keys.is_empty() || num_partitions <= 1 || df.height() == 0 {
        return Ok(vec![df.clone()]);
    }

    let n = num_partitions.min(64);
    let n_rows = df.height() as usize;

    // Phase 1: collect column references once
    let columns: Vec<&polars::prelude::Column> = keys.iter()
        .filter_map(|key| df.column(key.as_str()).ok())
        .collect();

    // Phase 2: single-pass hash → partition id for every row
    let mut pids: Vec<usize> = Vec::with_capacity(n_rows);
    for row in 0..n_rows {
        let mut h: u64 = 0;
        for col in &columns {
            let val = col.get(row).unwrap_or(AnyValue::Null);
            h = h.wrapping_mul(31).wrapping_add(hash_anyvalue(&val));
        }
        pids.push((h as usize) % n);
    }

    // Phase 3: single-pass index collection per partition (O(R), not O(R × P))
    let mut buckets: Vec<Vec<usize>> = (0..n).map(|_| Vec::new()).collect();
    for (row, &pid) in pids.iter().enumerate() {
        buckets[pid].push(row);
    }

    // Phase 4: extract partitions via take (faster than boolean-mask filter)
    let partitions: Vec<DataFrame> = buckets.into_iter()
        .map(|indices| {
            if indices.is_empty() {
                DataFrame::empty()
            } else {
                let idx_vals: Vec<u32> = indices.into_iter().map(|i| i as u32).collect();
                let idx = UInt32Chunked::from_slice(PlSmallStr::from("_idx"), &idx_vals);
                df.take(&idx).unwrap_or_else(|_| df.slice(0, 0))
            }
        })
        .collect();

    Ok(partitions)
}

/// Hash an AnyValue directly — zero allocation, no string conversion.
fn hash_anyvalue(val: &AnyValue) -> u64 {
    let mut h = std::collections::hash_map::DefaultHasher::new();
    val.hash(&mut h);
    h.finish()
}
