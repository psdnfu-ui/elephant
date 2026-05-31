//! group_by 分片 partial aggregate + merge。

pub mod merge;
pub mod partial;

use arrow::record_batch::RecordBatch;
use elephant_common::error::PipelineError;
use elephant_common::{AggMeta, FileSet, GroupMeta};
use elephant_common::config::Step;
use crate::runtime::ExecutionContext;

use crate::physical::operations::common::{
    op_warn, resolve_alias, shard_bytes, store_shard_map_output,
};
use crate::physical::operations::Operation;
use crate::physical::shard::{shard_pipeline, MapConfig, ShardPipelineParams};

pub use partial::partial_agg_batch;

pub struct GroupByOp;

impl Default for GroupByOp {
    fn default() -> Self {
        Self
    }
}

impl Operation for GroupByOp {
    fn name(&self) -> &'static str {
        "group_by"
    }

    fn execute(&self, step: &Step, ctx: &mut dyn ExecutionContext) -> Result<(), PipelineError> {
        let alias = resolve_alias(step, "grouped");
        let group_columns = step
            .group_columns
            .clone()
            .ok_or_else(|| PipelineError::Config("group_by: group_columns 缺失".into()))?;
        let aggregations = step
            .aggregations
            .clone()
            .ok_or_else(|| PipelineError::Config("group_by: aggregations 缺失".into()))?;

        let input_name = step.input.as_deref().unwrap_or("");
        let files = resolve_input_files(ctx, input_name, "group_by")?;
        let shards_in = files.len();

        if let Some(fs) = ctx.get_file_set(input_name) {
            let shard_key = fs.shard_key.clone();
            if let Some(ref sk) = shard_key {
                if sk.as_slice() != group_columns.as_slice() {
                    op_warn(
                        ctx,
                        "R02",
                        &format!(
                            "  group_by: shard_key {sk:?} != group_columns {group_columns:?}，merge 可能需 cross-shard shuffle"
                        ),
                    );
                }
            } else if !group_columns.is_empty() {
                op_warn(
                    ctx,
                    "R01",
                    "  group_by: 上游 FileSet 无 shard_key，建议先 collect(shard_by=group_columns)",
                );
            }
        }

        let group_meta = GroupMeta {
            group_columns: group_columns.clone(),
            aggregations: aggregations
                .iter()
                .map(|a| AggMeta {
                    column: a.column.clone(),
                    function: a.function.clone(),
                    alias: a.alias.clone(),
                })
                .collect(),
        };

        let cfg = ctx.runtime_config().clone();
        let max_bytes = shard_bytes(ctx);
        let read_threads = cfg.resolve_read_threads(step);
        let write_threads = cfg.resolve_write_threads(step);
        let temp_dir = ctx.resolve_work_dir("group_by");
        let prefix_partial = format!("gb_partial_{alias}");

        let partial_params = ShardPipelineParams {
            op_name: "group_by_partial".into(),
            prefix: prefix_partial.clone(),
            temp_dir: temp_dir.clone(),
            max_bytes,
            read_threads,
            write_threads,
            read_chunk_size: cfg.read_chunk_size,
            window_coefficient: cfg.window_coefficient,
            worker_threads: None,
        };

        let group_cols = group_columns.clone();
        let aggs = aggregations.clone();
        let partial_fs = shard_pipeline(
            &files,
            &partial_params,
            MapConfig::preserve_layout(),
            move |batch| partial::partial_agg_batch(&batch, &group_cols, &aggs),
        )?;

        let defer_to_write = ctx.group_by_defer_merge(&alias);

        if defer_to_write {
            let mut out_fs = partial_fs;
            if let Some(up) = ctx.get_file_set(input_name) {
                out_fs.inherit_meta_from(up);
            }
            out_fs.group_meta = Some(group_meta);
            let partial_count = out_fs.len();
            store_shard_map_output(ctx, &alias, out_fs)?;
            ctx.logger().info(&format!(
                "  group_by: shards_in={shards_in} partial_shards={partial_count} (merge 下沉至 write)"
            ));
            return Ok(());
        }

        let merged = merge::merge_partial_fileset(&partial_fs, &group_columns, &aggregations)?;

        let out_dir = temp_dir.join("final");
        std::fs::create_dir_all(&out_dir)?;
        let out_path = out_dir.join(format!("{alias}_0000.parquet"));
        if merged.num_rows() > 0 {
            elephant_common::write_parquet_batches(&out_path, &merged.schema(), &[merged])?;
            store_shard_map_output(ctx, &alias, FileSet::single(out_path))?;
        } else {
            store_shard_map_output(ctx, &alias, FileSet::empty())?;
        }

        let groups_out = ctx.get_file_set(&alias).map(|fs| fs.len()).unwrap_or(0);
        ctx.logger().info(&format!(
            "  group_by: shards_in={shards_in} partial_shards={} groups_out={groups_out} read_threads={read_threads} write_threads={write_threads}",
            partial_fs.len(),
        ));

        Ok(())
    }
}

fn resolve_input_files(
    ctx: &mut dyn ExecutionContext,
    input_name: &str,
    op_name: &str,
) -> Result<Vec<std::path::PathBuf>, PipelineError> {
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
    let temp_dir = ctx.resolve_work_dir(op_name).join("_input");
    std::fs::create_dir_all(&temp_dir)?;
    let path = temp_dir.join("in_0000.parquet");
    let schema = batches[0].schema();
    elephant_common::write_parquet_batches(&path, &schema, &batches)?;
    Ok(vec![path])
}
