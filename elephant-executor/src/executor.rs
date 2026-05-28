//! 执行引擎（Arrow 版本）。

use std::path::Path;
use std::time::Instant;

use elephant_common::error::PipelineError;
use elephant_config::config::PipelineConfig;
use elephant_config::CliRunArgs;
use elephant_context::{Context, RuntimeConfig};
use elephant_ops::operations;

pub fn run_pipeline(yaml_path: &Path, cli_args: &CliRunArgs) -> Result<(), PipelineError> {
    let content = std::fs::read_to_string(yaml_path)?;
    run_pipeline_from_str(&content, cli_args)
}

pub fn run_pipeline_from_str(yaml_str: &str, cli_args: &CliRunArgs) -> Result<(), PipelineError> {
    let config: PipelineConfig = serde_yaml::from_str(yaml_str)?;

    let mut runtime_cfg = RuntimeConfig::from_exec_config(&config.execution);
    if let Some(ref level) = cli_args.log_level { runtime_cfg.log_level = level.clone(); }
    if let Some(ref file) = cli_args.log_file { runtime_cfg.log_file = Some(file.clone()); }

    let mut ctx = Context::new(runtime_cfg);
    if let Some(ref datasets) = config.datasets {
        ctx.init_config(Some(datasets), config.schemas.as_ref());
    }

    execute_steps(&config.pipeline, &mut ctx)?;

    if let Some(ref tasks) = config.tasks {
        for task in tasks {
            if !task.enable { continue; }
            ctx.set_current_task(&task.name);
            execute_steps(&task.pipeline, &mut ctx)?;
            ctx.publish_task_outputs();
        }
    }

    ctx.cleanup_temp();
    Ok(())
}

fn execute_steps(steps: &[elephant_config::config::Step], ctx: &mut Context) -> Result<(), PipelineError> {
    for (i, step) in steps.iter().enumerate() {
        let start = Instant::now();
        let op_name = step.operation.as_str();

        // 执行器不参与 FileSet 编排 — 算子内部自行处理 shard→merge
        operations::execute_step(step, ctx)?;

        let elapsed = start.elapsed();
        let rows = ctx.last().map(|ds| ds.row_count()).unwrap_or(0);
        ctx.logger.step(i + 1, op_name, elapsed.as_millis() as u64, rows, 0);
    }
    Ok(())
}
