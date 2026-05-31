//! union — 流式纵向合并 + re-shard。

use std::path::PathBuf;
use std::sync::atomic::AtomicUsize;
use std::sync::Arc;

use arrow::record_batch::RecordBatch;
use elephant_common::error::PipelineError;
use elephant_common::{write_parquet_batches, FileSet, ShardWriter};
use elephant_common::config::Step;
use crate::runtime::{Dataset, ExecutionContext};
use elephant_storage::batch_stream;

use crate::physical::operations::common::{get_batches, resolve_alias, shard_bytes};
use crate::physical::operations::Operation;

#[derive(Default)]
pub struct UnionOp;

impl Operation for UnionOp {
    fn name(&self) -> &'static str {
        "union"
    }

    fn execute(&self, step: &Step, ctx: &mut dyn ExecutionContext) -> Result<(), PipelineError> {
        let alias = resolve_alias(step, "union");
        let paths = collect_input_paths(ctx, step)?;

        if paths.is_empty() {
            ctx.store(alias.clone(), Dataset::empty());
            store_union_fileset(ctx, &alias, FileSet::empty())?;
            return Ok(());
        }

        let schema = batch_stream::infer_parquet_schema(&paths[0])?;
        let mb = shard_bytes(ctx);
        let temp_dir = ctx.resolve_work_dir("union");
        std::fs::create_dir_all(&temp_dir)?;

        let counter = Arc::new(AtomicUsize::new(0));
        let mut writer = ShardWriter::new(
            schema.clone(),
            mb,
            temp_dir.clone(),
            "union".into(),
            Arc::clone(&counter),
        );

        let mut out_paths: Vec<PathBuf> = Vec::new();
        for path in &paths {
            let stream = batch_stream::stream_shard_file(path)?;
            for batch in stream {
                out_paths.extend(writer.feed(batch?)?);
            }
        }
        out_paths.extend(writer.flush()?);

        let fs = if out_paths.is_empty() {
            FileSet::empty()
        } else {
            FileSet::new(out_paths)
        };

        ctx.store(
            alias.clone(),
            Dataset::Batches(vec![RecordBatch::new_empty(schema)]),
        );
        store_union_fileset(ctx, &alias, fs)?;
        Ok(())
    }
}

fn store_union_fileset(
    ctx: &mut dyn ExecutionContext,
    alias: &str,
    fs: FileSet,
) -> Result<(), PipelineError> {
    if !fs.is_empty() {
        ctx.store_file_set(alias.to_string(), fs);
    }
    Ok(())
}

fn collect_input_paths(
    ctx: &mut dyn ExecutionContext,
    step: &Step,
) -> Result<Vec<PathBuf>, PipelineError> {
    let mut paths = Vec::new();
    let mut names: Vec<String> = Vec::new();

    if let Some(input_name) = &step.input {
        names.push(input_name.clone());
    }
    if let Some(inputs) = &step.inputs {
        names.extend(inputs.iter().cloned());
    }

    for name in names {
        if let Some(fs) = ctx.get_file_set(&name) {
            paths.extend(fs.files().iter().cloned());
            continue;
        }
        if let Ok(ds) = ctx.get(&name) {
            let batches: Vec<RecordBatch> = get_batches(ds).to_vec();
            if batches.is_empty() {
                continue;
            }
            let schema = batches[0].schema();
            let mat_dir = ctx.resolve_work_dir("union").join(format!("mat_{name}"));
            std::fs::create_dir_all(&mat_dir)?;
            let path = mat_dir.join("in_0000.parquet");
            write_parquet_batches(&path, &schema, &batches)?;
            paths.push(path);
        }
    }

    Ok(paths)
}
