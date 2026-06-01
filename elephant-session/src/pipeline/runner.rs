//! YAML 流水线 runner — 与 ElephantSession 共用 workspace/catalog。

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

use elephant_common::error::PipelineError;
use elephant_common::to_utf8;
use elephant_common::config::{CliRunArgs, PipelineConfig, Step};
use elephant_common::FileSet;

use crate::cache::scan_source_key;
use crate::runtime::{Context, Dataset, ExecutionContext, RuntimeConfig};
use crate::session::ElephantSession;

use super::checkpoint::{self, Checkpoint, CompletedStep};
use super::preflight::{handle_report, merge_acked_warnings, validate_pipeline};

pub fn run_pipeline(yaml_path: &Path, cli_args: &CliRunArgs) -> Result<(), PipelineError> {
    let bytes = std::fs::read(yaml_path)
        .map_err(|e| PipelineError::Config(format!("无法读取流水线文件: {e}")))?;
    let content = to_utf8(&bytes).map_err(|e| {
        PipelineError::Config(format!(
            "流水线文件编码错误: {e}\n  文件: {}",
            yaml_path.display()
        ))
    })?;
    run_pipeline_from_str(&content, cli_args)
}

pub fn run_pipeline_from_str(yaml_str: &str, cli_args: &CliRunArgs) -> Result<(), PipelineError> {
    let config: PipelineConfig = serde_yaml::from_str(yaml_str)?;

    let (report, mut hints) = validate_pipeline(&config)?;
    let proceed = handle_report(&report, cli_args.assume_yes, cli_args.dry_run)?;
    if !proceed {
        return Ok(());
    }
    if report.has_warnings() {
        merge_acked_warnings(&mut hints, &report.warning_codes());
    }

    let mut runtime_cfg = RuntimeConfig::from_exec_config(&config.execution);
    if let Some(ref level) = cli_args.log_level {
        runtime_cfg.log_level = level.clone();
    }
    if let Some(ref file) = cli_args.log_file {
        runtime_cfg.log_file = Some(file.clone());
    }
    if let Some(rt) = cli_args.read_threads {
        runtime_cfg.read_threads = Some(rt);
    }
    if let Some(wt) = cli_args.write_threads {
        runtime_cfg.write_threads = Some(wt);
    }
    if let Some(ref ws) = cli_args.workspace {
        runtime_cfg.workspace = ws.clone();
    }

    let resume = cli_args.resume || config.execution.resume;
    let pipeline_hash = checkpoint::pipeline_sha256(yaml_str);
    let workspace = PathBuf::from(&runtime_cfg.workspace);
    let cp_path = checkpoint::checkpoint_path(&workspace, &pipeline_hash);

    let session = Arc::new(
        ElephantSession::builder()
            .app_name("elephant")
            .workspace(&runtime_cfg.workspace)
            .build()?,
    );

    let mut ctx = Context::new(runtime_cfg);
    ctx.set_session(Arc::clone(&session));
    ctx.init_config(config.datasets.as_ref(), config.schemas.as_ref());
    ctx.set_pipeline_hints(hints);
    ctx.set_sql_materialize(true);

    execute_steps_with_checkpoint(&config.pipeline, &mut ctx, &cp_path, &pipeline_hash, resume)?;

    if let Some(ref tasks) = config.tasks {
        for task in tasks {
            if !task.enable {
                continue;
            }
            ctx.set_current_task(&task.name);
            execute_steps_with_checkpoint(&task.pipeline, &mut ctx, &cp_path, &pipeline_hash, resume)?;
            ctx.publish_task_outputs();
        }
    }

    if !resume {
        ctx.cleanup_temp();
    }
    Ok(())
}

fn execute_steps_with_checkpoint(
    steps: &[Step],
    ctx: &mut Context,
    cp_path: &Path,
    pipeline_hash: &str,
    resume: bool,
) -> Result<(), PipelineError> {
    let mut cp = if resume {
        checkpoint::load_checkpoint(cp_path).unwrap_or_else(|| Checkpoint::new(pipeline_hash))
    } else {
        Checkpoint::new(pipeline_hash)
    };

    let skip_until = if resume {
        cp.last_completed_index().map(|i| i + 1).unwrap_or(0)
    } else {
        0
    };

    if resume {
        for cs in &cp.completed_steps {
            restore_step_state(ctx, cs)?;
        }
    }

    for (i, step) in steps.iter().enumerate() {
        if i < skip_until {
            if let Some(cs) = cp.completed_steps.iter().find(|s| s.index == i) {
                ctx.logger().step(i + 1, &cs.operation, cs.elapsed_ms, cs.row_count, 0);
                ctx.logger().info("  ⏭  跳过（已完成）");
            }
            continue;
        }

        let start = Instant::now();
        let op_name = step.operation.as_str();

        let old_cols: Option<Vec<String>> = ctx
            .last_alias()
            .and_then(|a| ctx.get_file_set(&a))
            .and_then(|fs| fs.schema_columns());

        // read 步骤：设置 source_key 用于缓存体系
        if step.operation == "read" {
            if let Some(ref source) = step.source {
                ctx.set_source_key(scan_source_key(&[source.path.clone()]));
            }
        }

        let session = ctx.session_arc().ok_or_else(|| PipelineError::Config("pipeline requires ElephantSession".into()))?;
        session.execute_pipeline_step(step, ctx)?;

        let elapsed = start.elapsed();
        let rows = ctx.last().ok().map(|ds| ds.row_count()).unwrap_or(0);
        ctx.logger().step(i + 1, op_name, elapsed.as_millis() as u64, rows, 0);

        let new_cols: Option<Vec<String>> = ctx
            .last_alias()
            .and_then(|a| ctx.get_file_set(&a))
            .and_then(|fs| fs.schema_columns());
        let fmt_cols = |cols: &[String]| cols.join(", ");

        match op_name {
            "read" => {
                if let Some(ref cols) = new_cols
                    && !cols.is_empty()
                {
                    ctx.logger().info(&format!("  📖 cols: [{}]", fmt_cols(cols)));
                }
            }
            "write" => {
                if let Some(ref cols) = old_cols
                    && !cols.is_empty()
                {
                    ctx.logger().info(&format!("  📝 cols: [{}]", fmt_cols(cols)));
                }
            }
            _ => {
                if let (Some(old), Some(new)) = (&old_cols, &new_cols)
                    && old != new
                {
                    ctx.logger().info(&format!(
                        "  🔄 cols: [{}] → [{}]",
                        fmt_cols(old),
                        fmt_cols(new)
                    ));
                }
            }
        }

        let alias = ctx.last_alias().unwrap_or_else(|| "unknown".into());
        cp.record_step(CompletedStep {
            index: i,
            operation: op_name.to_string(),
            step_id: step.id.clone(),
            alias,
            elapsed_ms: elapsed.as_millis() as u64,
            row_count: rows,
        });

        if resume {
            checkpoint::save_checkpoint(cp_path, &cp)?;
        }
    }

    if resume && !cp.completed_steps.is_empty() {
        checkpoint::save_checkpoint(cp_path, &cp)?;
    }

    Ok(())
}

fn restore_step_state(ctx: &mut Context, cs: &CompletedStep) -> Result<(), PipelineError> {
    let workspace_root = ctx.step_temp_dir_root();
    let step_dir = workspace_root.join(format!("step_{:03}_{}", cs.index + 1, cs.operation));

    if !step_dir.exists() {
        ctx.logger().warn(&format!(
            "  步骤 {} ({}) 的 workspace 目录不存在: {}",
            cs.index + 1,
            cs.operation,
            step_dir.display()
        ));
        return Ok(());
    }

    let mut parquet_files: Vec<PathBuf> = Vec::new();
    if let Ok(entries) = std::fs::read_dir(&step_dir) {
        for entry in entries.flatten() {
            let path = entry.path();
            if path.extension().is_some_and(|e| e == "parquet") {
                parquet_files.push(path);
            }
        }
    }
    parquet_files.sort();

    if parquet_files.is_empty() {
        return Ok(());
    }

    let fs = FileSet::new(parquet_files);
    ctx.store(cs.alias.clone(), Dataset::empty());
    ctx.store_file_set(cs.alias.clone(), fs);

    Ok(())
}