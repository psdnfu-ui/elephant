//! join — read 同构三阶段：co-located 分片对 / broadcast-right 流式 join。

mod broadcast;
mod co_located;
mod kernel;
mod resolve;

use elephant_common::error::PipelineError;
use elephant_common::config::Step;
use crate::runtime::ExecutionContext;

use crate::physical::operations::common::{op_warn, resolve_alias, resolve_side_files, shard_bytes, store_shard_map_output};
use crate::physical::operations::Operation;
use crate::physical::shard::ShardPipelineParams;

pub struct JoinOp;

impl Default for JoinOp {
    fn default() -> Self {
        Self
    }
}

impl Operation for JoinOp {
    fn name(&self) -> &'static str {
        "join"
    }

    fn execute(&self, step: &Step, ctx: &mut dyn ExecutionContext) -> Result<(), PipelineError> {
        let alias = resolve_alias(step, "joined");
        let how = step.how.as_deref().unwrap_or("inner");
        if matches!(how, "outer" | "cross") {
            return Err(PipelineError::Config(format!(
                "join: how='{how}' 尚未支持"
            )));
        }
        let join_col = step
            .on
            .as_ref()
            .and_then(|v| v.first())
            .ok_or_else(|| PipelineError::Config("join: on 列缺失".into()))?
            .clone();
        let suffix = step.suffix.as_deref().unwrap_or("_right").to_string();
        let left_name = step.input.as_deref().unwrap_or("");
        let right_name = resolve::resolve_right_name(step);

        let left_files = resolve_side_files(ctx, left_name, "join", "left")?;
        let right_files = resolve_side_files(ctx, right_name, "join", "right")?;

        if left_files.is_empty() || right_files.is_empty() {
            store_shard_map_output(ctx, &alias, elephant_common::FileSet::empty())?;
            return Ok(());
        }

        let join_cols = vec![join_col.clone()];
        let co_located = resolve::can_co_located(ctx, left_name, right_name, &join_cols);

        if !co_located {
            if let Some(fs) = ctx.get_file_set(left_name) {
                let left_sk = fs.shard_key.clone();
                if left_sk.is_none() {
                    op_warn(
                        ctx,
                        "R01",
                        "  join: 左表 FileSet 无 shard_key，建议先 collect(shard_by=on)",
                    );
                } else if left_sk.as_deref() != Some(join_cols.as_slice()) {
                    op_warn(
                        ctx,
                        "R02",
                        &format!(
                            "  join: 左表 shard_key {:?} != on {:?}，使用 broadcast 路径",
                            left_sk, join_cols
                        ),
                    );
                }
            }
            if let Some(fs) = ctx.get_file_set(right_name)
                && fs.shard_key.is_none() {
                    op_warn(
                        ctx,
                        "R01",
                        "  join: 右表 FileSet 无 shard_key，建议先 collect(shard_by=on)",
                    );
                }
            op_warn(
                ctx,
                "R06",
                "  join: 非 co-located，结果为 broadcast/分片内 join 语义",
            );
        }

        let cfg = ctx.runtime_config().clone();
        let max_bytes = shard_bytes(ctx);
        let read_threads = cfg.resolve_read_threads(step);
        let write_threads = cfg.resolve_write_threads(step);
        let temp_dir = ctx.resolve_work_dir("join");
        let prefix = format!("join_{alias}");

        let params = ShardPipelineParams {
            op_name: "join".into(),
            prefix: prefix.clone(),
            temp_dir,
            max_bytes,
            read_threads,
            write_threads,
            read_chunk_size: cfg.read_chunk_size,
            window_coefficient: cfg.window_coefficient,
            worker_threads: None,
        };

        let shards_in = left_files.len();
        let out_fs = if co_located {
            co_located::join_co_located(
                &left_files,
                &right_files,
                &params,
                &join_col,
                how,
                &suffix,
            )?
        } else {
            let right_batches = resolve::load_side_batches(ctx, right_name)?;
            broadcast::join_broadcast(
                &left_files,
                right_batches,
                &params,
                &join_col,
                how,
                &suffix,
            )?
        };

        store_shard_map_output(ctx, &alias, out_fs.clone())?;

        let path_label = if co_located { "co_located" } else { "broadcast" };
        ctx.logger().info(&format!(
            "  join: path={path_label} shards_in={shards_in} shards_out={} read_threads={read_threads} write_threads={write_threads}",
            out_fs.len(),
        ));

        Ok(())
    }
}
