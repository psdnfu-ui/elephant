//! sample — 取样（YAML per-shard + SQL 全局 reservoir）。

use std::path::Path;

use arrow::record_batch::RecordBatch;
use elephant_common::error::PipelineError;
use elephant_common::config::Step;
use elephant_common::{write_parquet_batches, FileSet};
use crate::runtime::ExecutionContext;
use rand::Rng;
use rand::SeedableRng;

use crate::physical::operations::common::{resolve_alias, store_shard_map_output};
use crate::physical::operations::Operation;
use crate::physical::shard::{shard_map, MapConfig};

#[derive(Default)]
pub struct SampleOp;

impl Operation for SampleOp {
    fn name(&self) -> &'static str {
        "sample"
    }

    fn execute(&self, step: &Step, ctx: &mut dyn ExecutionContext) -> Result<(), PipelineError> {
        let alias = resolve_alias(step, "sampled");
        let n = step.n;
        let frac = step.fraction;
        let input_name = step.input.as_deref().unwrap_or("");
        let prefix = format!("sample_{alias}");
        let out_fs = shard_map(
            step,
            ctx,
            input_name,
            "sample",
            &prefix,
            MapConfig::byte_budget(),
            move |batch| sample_one(&batch, n, frac),
        )?;
        store_shard_map_output(ctx, &alias, out_fs)
    }
}

/// SQL TABLESAMPLE：对完整 FileSet 做全局 reservoir 抽样。
pub fn global_sample_file_set(
    fs: &FileSet,
    n: Option<usize>,
    fraction: Option<f64>,
    seed: Option<u64>,
    work_dir: &Path,
) -> Result<FileSet, PipelineError> {
    let batches = fs.read_all()?;
    if batches.is_empty() {
        return Ok(FileSet::empty());
    }
    let sampled = global_sample_batches(&batches, n, fraction, seed)?;
    if sampled.is_empty() {
        return Ok(FileSet::empty());
    }
    std::fs::create_dir_all(work_dir).map_err(PipelineError::Io)?;
    let path = work_dir.join("shard_000.parquet");
    let schema = sampled[0].schema();
    write_parquet_batches(&path, &schema, &sampled)?;
    Ok(FileSet::single(path))
}

/// 全局 reservoir 抽样，返回一个或多个 RecordBatch（按输入 schema 合并）。
pub fn global_sample_batches(
    batches: &[RecordBatch],
    n: Option<usize>,
    fraction: Option<f64>,
    seed: Option<u64>,
) -> Result<Vec<RecordBatch>, PipelineError> {
    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    if total_rows == 0 {
        return Ok(Vec::new());
    }

    let k = sample_count(total_rows, n, fraction);
    if k == 0 {
        return Ok(vec![RecordBatch::new_empty(batches[0].schema())]);
    }
    if k >= total_rows {
        return Ok(batches.to_vec());
    }

    let mut rng = match seed {
        Some(s) => rand::rngs::StdRng::seed_from_u64(s),
        None => rand::rngs::StdRng::from_entropy(),
    };

    let mut reservoir: Vec<usize> = Vec::with_capacity(k);
    for i in 0..total_rows {
        if i < k {
            reservoir.push(i);
        } else {
            let j = rng.gen_range(0..=i);
            if j < k {
                reservoir[j] = i;
            }
        }
    }
    reservoir.sort_unstable();
    take_global_rows(batches, &reservoir)
}

fn sample_count(total_rows: usize, n: Option<usize>, fraction: Option<f64>) -> usize {
    if let Some(n) = n {
        n.min(total_rows)
    } else if let Some(f) = fraction {
        ((total_rows as f64) * f.clamp(0.0, 1.0)).floor() as usize
    } else {
        total_rows
    }
}

fn take_global_rows(
    batches: &[RecordBatch],
    indices: &[usize],
) -> Result<Vec<RecordBatch>, PipelineError> {
    if indices.is_empty() {
        return Ok(Vec::new());
    }
    let schema = batches[0].schema();
    let mut out_columns: Vec<Vec<arrow::array::ArrayRef>> =
        (0..schema.fields().len()).map(|_| Vec::new()).collect();

    let mut batch_start = 0usize;
    let mut idx_i = 0usize;
    for batch in batches {
        let rows = batch.num_rows();
        while idx_i < indices.len() && indices[idx_i] < batch_start + rows {
            let local = indices[idx_i] - batch_start;
            for col in 0..batch.num_columns() {
                let taken = arrow::compute::take(
                    batch.column(col).as_ref(),
                    &arrow::array::UInt64Array::from(vec![local as u64]),
                    None,
                )
                .map_err(PipelineError::Arrow)?;
                out_columns[col].push(taken);
            }
            idx_i += 1;
        }
        batch_start += rows;
    }

    let columns: Result<Vec<_>, PipelineError> = out_columns
        .into_iter()
        .map(|parts| {
            let refs: Vec<_> = parts.iter().map(|a| a.as_ref()).collect();
            arrow::compute::concat(&refs).map_err(PipelineError::Arrow)
        })
        .collect();
    Ok(vec![RecordBatch::try_new(schema, columns?)?])
}

fn sample_one(
    b: &RecordBatch,
    n: Option<usize>,
    frac: Option<f64>,
) -> Result<RecordBatch, PipelineError> {
    let total = b.num_rows();
    let count = sample_count(total, n, frac);
    let mut rng = rand::thread_rng();
    let mut indices: Vec<usize> = (0..total).collect();
    for i in (1..total).rev() {
        indices.swap(i, rng.gen_range(0..=i));
    }
    indices.truncate(count);
    indices.sort();
    let idx = arrow::array::UInt64Array::from(indices.iter().map(|&i| i as u64).collect::<Vec<_>>());
    let mut nc = Vec::new();
    for i in 0..b.num_columns() {
        nc.push(
            arrow::compute::take(b.column(i).as_ref(), &idx, None).map_err(PipelineError::Arrow)?,
        );
    }
    Ok(RecordBatch::try_new(b.schema(), nc)?)
}

#[cfg(test)]
mod global_tests {
    use std::sync::Arc;

    use super::*;
    use arrow::array::{Int32Array, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};

    fn make_batches(n: usize) -> Vec<RecordBatch> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("label", DataType::Utf8, false),
        ]));
        let ids: Int32Array = (0..n as i32).collect();
        let label_vals: Vec<String> = (0..n).map(|i| format!("r{i}")).collect();
        let labels = StringArray::from(label_vals);
        vec![RecordBatch::try_new(
            schema,
            vec![Arc::new(ids), Arc::new(labels)],
        )
        .unwrap()]
    }

    #[test]
    fn global_sample_exact_rows() {
        let batches = make_batches(1000);
        let out = global_sample_batches(&batches, Some(50), None, Some(42)).unwrap();
        let rows: usize = out.iter().map(|b| b.num_rows()).sum();
        assert_eq!(rows, 50);
    }

    #[test]
    fn global_sample_seed_reproducible() {
        let batches = make_batches(200);
        let a = global_sample_batches(&batches, Some(10), None, Some(99)).unwrap();
        let b = global_sample_batches(&batches, Some(10), None, Some(99)).unwrap();
        assert_eq!(
            a[0].column(0).as_any().downcast_ref::<Int32Array>().unwrap().values(),
            b[0].column(0).as_any().downcast_ref::<Int32Array>().unwrap().values(),
        );
    }

    #[test]
    fn global_sample_n_exceeds_total_returns_all() {
        let batches = make_batches(5);
        let out = global_sample_batches(&batches, Some(100), None, None).unwrap();
        assert_eq!(out.iter().map(|b| b.num_rows()).sum::<usize>(), 5);
    }

    #[test]
    fn global_sample_fraction() {
        let batches = make_batches(100);
        let out = global_sample_batches(&batches, None, Some(0.1), Some(1)).unwrap();
        assert_eq!(out.iter().map(|b| b.num_rows()).sum::<usize>(), 10);
    }
}
