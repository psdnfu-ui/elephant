//! group_apply — 分组子 pipeline（Scan → Execute → Concat）。

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow::array::{Array, StringArray, UInt64Array};
use arrow::compute::{concat_batches, take};
use arrow::datatypes::DataType;
use arrow::record_batch::RecordBatch;
use elephant_common::error::PipelineError;
use elephant_common::{write_parquet_batches, FileSet};
use elephant_common::config::Step;
use crate::runtime::ExecutionContext;
use elephant_storage::batch_stream;

use crate::physical::group::run_sub_pipeline;
use crate::physical::operations::common::{resolve_alias, store_shard_map_output};
use crate::physical::operations::Operation;

pub struct GroupApplyOp;

impl Default for GroupApplyOp {
    fn default() -> Self {
        Self
    }
}

impl Operation for GroupApplyOp {
    fn name(&self) -> &'static str {
        "group_apply"
    }

    fn execute(&self, step: &Step, ctx: &mut dyn ExecutionContext) -> Result<(), PipelineError> {
        let alias = resolve_alias(step, "applied");
        let group_columns = step
            .group_columns
            .clone()
            .ok_or_else(|| PipelineError::Config("group_apply: group_columns 缺失".into()))?;
        let sub_pipeline = step
            .sub_pipeline
            .clone()
            .ok_or_else(|| PipelineError::Config("group_apply: pipeline 缺失".into()))?;

        let on_error = step.on_error.as_deref().unwrap_or("abort");
        let parallel = step.parallel.unwrap_or(false);
        let max_concurrency = step
            .max_concurrency
            .or(ctx.runtime_config().n_threads)
            .unwrap_or(4);

        let input_name = step.input.as_deref().unwrap_or("");
        let files = resolve_input_files(ctx, input_name, "group_apply")?;
        if files.is_empty() {
            store_shard_map_output(ctx, &alias, FileSet::empty())?;
            return Ok(());
        }

        let temp_dir = ctx.step_temp_dir("group_apply");
        let groups_dir = temp_dir.join("groups");
        std::fs::create_dir_all(&groups_dir)?;

        let group_batches = scan_groups(&files, &group_columns, &groups_dir)?;

        let worker_threads = if parallel {
            max_concurrency.min(group_batches.len()).max(1)
        } else {
            1
        };

        let mut outputs: Vec<RecordBatch> = Vec::new();
        let mut errors: Vec<PipelineError> = Vec::new();

        let group_count = group_batches.len();

        if worker_threads == 1 {
            for (keys, batch) in group_batches {
                match execute_one_group(ctx, &sub_pipeline, keys, batch, &groups_dir) {
                    Ok(Some(b)) if b.num_rows() > 0 => outputs.push(b),
                    Ok(_) => {}
                    Err(e) => {
                        if on_error == "skip" {
                            ctx.logger().warn(&format!("  group_apply skip: {e}"));
                        } else {
                            return Err(e);
                        }
                    }
                }
            }
        } else {
            use std::sync::atomic::{AtomicUsize, Ordering};
            use std::sync::Mutex;
            use std::thread;

            let next = Arc::new(AtomicUsize::new(0));
            let out_mtx = Arc::new(Mutex::new(Vec::<RecordBatch>::new()));
            let err_mtx = Arc::new(Mutex::new(Vec::<PipelineError>::new()));
            let groups = Arc::new(group_batches);
            let sub = Arc::new(sub_pipeline);
            let parent_state = ctx.shared_state();
            let groups_dir = groups_dir.clone();

            let mut handles = Vec::with_capacity(worker_threads);
            for _ in 0..worker_threads {
                let next = Arc::clone(&next);
                let out_mtx = Arc::clone(&out_mtx);
                let err_mtx = Arc::clone(&err_mtx);
                let groups = Arc::clone(&groups);
                let sub = Arc::clone(&sub);
                let parent_state = parent_state.clone();
                let groups_dir = groups_dir.clone();

                handles.push(thread::spawn(move || {
                    let parent =
                        crate::runtime::Context::from_shared(parent_state);
                    loop {
                        let i = next.fetch_add(1, Ordering::Relaxed);
                        if i >= groups.len() {
                            break;
                        }
                        let (keys, batch) = &groups[i];
                        let group_temp = groups_dir.join(format!("g_{i:06}"));
                        match run_sub_pipeline(
                            sub.as_ref(),
                            &parent,
                            batch.clone(),
                            keys,
                            group_temp,
                        ) {
                            Ok(Some(b)) if b.num_rows() > 0 => {
                                out_mtx.lock().unwrap().push(b);
                            }
                            Ok(_) => {}
                            Err(e) => err_mtx.lock().unwrap().push(e),
                        }
                    }
                }));
            }

            for h in handles {
                let _ = h.join();
            }

            outputs = out_mtx.lock().unwrap().drain(..).collect();
            errors = err_mtx.lock().unwrap().drain(..).collect();
        }

        if !errors.is_empty() {
            if on_error == "skip" {
                for e in &errors {
                    ctx.logger().warn(&format!("  group_apply skip: {e}"));
                }
            } else {
                return Err(errors.into_iter().next().unwrap());
            }
        }

        let out_fs = if outputs.is_empty() {
            FileSet::empty()
        } else {
            let schema = outputs[0].schema();
            let merged = concat_batches(&schema, &outputs)?;
            let out_path = temp_dir.join(format!("{alias}_0000.parquet"));
            write_parquet_batches(&out_path, &schema, &[merged])?;
            FileSet::single(out_path)
        };

        store_shard_map_output(ctx, &alias, out_fs)?;
        ctx.logger().info(&format!(
            "  group_apply: groups={group_count} parallel={parallel} workers={worker_threads}"
        ));

        Ok(())
    }
}

fn execute_one_group(
    ctx: &mut dyn ExecutionContext,
    sub_pipeline: &[Step],
    keys: HashMap<String, String>,
    batch: RecordBatch,
    groups_dir: &Path,
) -> Result<Option<RecordBatch>, PipelineError> {
    let i = keys.values().next().cloned().unwrap_or_default();
    let group_temp = groups_dir.join(format!("exec_{i}"));
    run_sub_pipeline(sub_pipeline, ctx, batch, &keys, group_temp)
}

type GroupBatch = (HashMap<String, String>, RecordBatch);

fn scan_groups(
    files: &[PathBuf],
    group_columns: &[String],
    groups_dir: &Path,
) -> Result<Vec<GroupBatch>, PipelineError> {
    let mut result = Vec::new();
    let mut group_idx = 0usize;

    for path in files {
        let stream = batch_stream::stream_shard_file(path)?;
        let mut file_batches = Vec::new();
        for batch in stream {
            file_batches.push(batch?);
        }
        if file_batches.is_empty() {
            continue;
        }
        let schema = file_batches[0].schema();
        let flat = if file_batches.len() == 1 {
            file_batches.into_iter().next().unwrap()
        } else {
            concat_batches(&schema, &file_batches)?
        };

        let mut map: HashMap<Vec<u8>, Vec<usize>> = HashMap::new();
        for row in 0..flat.num_rows() {
            let key = row_key(&flat, group_columns, row)?;
            map.entry(key).or_default().push(row);
        }

        let mut keys: Vec<Vec<u8>> = map.keys().cloned().collect();
        keys.sort();

        for key in keys {
            let rows = &map[&key];
            let idx = UInt64Array::from(rows.iter().map(|&r| r as u64).collect::<Vec<_>>());
            let mut cols = Vec::new();
            for c in 0..flat.num_columns() {
                cols.push(take(flat.column(c).as_ref(), &idx, None).map_err(PipelineError::Arrow)?);
            }
            let batch = RecordBatch::try_new(schema.clone(), cols)?;
            let mut group_keys = HashMap::new();
            for col in group_columns {
                let ci = schema.index_of(col).map_err(|_| {
                    PipelineError::Config(format!("group_apply: 列 '{col}' 不存在"))
                })?;
                let val = cell_to_string(batch.column(ci).as_ref(), 0)?;
                group_keys.insert(col.clone(), val);
            }
            let group_dir = groups_dir.join(format!("{group_idx:06}"));
            std::fs::create_dir_all(&group_dir)?;
            let _ = group_dir;
            result.push((group_keys, batch));
            group_idx += 1;
        }
    }

    Ok(result)
}

fn row_key(
    batch: &RecordBatch,
    group_columns: &[String],
    row: usize,
) -> Result<Vec<u8>, PipelineError> {
    let mut key = Vec::new();
    for col in group_columns {
        let ci = batch
            .schema()
            .index_of(col)
            .map_err(|_| PipelineError::Config(format!("列 '{col}' 不存在")))?;
        key.extend(col.as_bytes());
        key.push(0);
        key.extend(cell_to_string(batch.column(ci).as_ref(), row)?.as_bytes());
        key.push(1);
    }
    Ok(key)
}

fn cell_to_string(arr: &dyn Array, row: usize) -> Result<String, PipelineError> {
    if arr.is_null(row) {
        return Ok(String::new());
    }
    match arr.data_type() {
        DataType::Utf8 => Ok(arr.as_any().downcast_ref::<StringArray>().unwrap().value(row).to_string()),
        other => Err(PipelineError::Type(format!(
            "group_apply: 不支持的分组列类型 {other:?}"
        ))),
    }
}

fn resolve_input_files(
    ctx: &mut dyn ExecutionContext,
    input_name: &str,
    op_name: &str,
) -> Result<Vec<PathBuf>, PipelineError> {
    if let Some(fs) = ctx.get_file_set(input_name) {
        return Ok(fs.files().to_vec());
    }
    let batches: Vec<RecordBatch> = {
        let input = ctx.resolve_input(Some(input_name))?;
        crate::physical::operations::common::get_batches(input).to_vec()
    };
    if batches.is_empty() {
        return Ok(vec![]);
    }
    let temp_dir = ctx.step_temp_dir(op_name).join("_input");
    std::fs::create_dir_all(&temp_dir)?;
    let path = temp_dir.join("in_0000.parquet");
    write_parquet_batches(&path, &batches[0].schema(), &batches)?;
    Ok(vec![path])
}
