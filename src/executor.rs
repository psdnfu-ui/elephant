//! 执行引擎：解析 YAML 配置，初始化上下文，按序执行流水线。
//!
//! 支持三种执行模式：
//! - **eager**：每步立即 collect，适合小数据集和调试
//! - **lazy**：构建查询计划，write 时统一 collect
//! - **streaming**：LazyFrame + with_streaming，逐块处理大数据集
//!
//! 支持多任务编排：在一个 YAML 中定义多个 task，任务间可动态引用输出。
//!
//! 大文件优化：启动时根据配置设置 POLARS_TEMP_DIR / POLARS_MAX_THREADS 等环境变量。
//!
//! 进度条：每个任务和步骤都有可视化进度条。

use indicatif::{MultiProgress, ProgressBar, ProgressStyle};
use std::path::Path;

use crate::config::PipelineConfig;
use crate::context::{Context, ExecutionMode, RuntimeConfig};
use crate::error::PipelineError;
use crate::operations;

/// 构建进度条统一样式。
fn progress_style() -> ProgressStyle {
    ProgressStyle::default_bar()
        .template(
            "{spinner:.green} [{elapsed_precise}] [{bar:30.cyan/blue}] {pos}/{len} {msg}",
        )
        .unwrap()
        .progress_chars("━╸─")
}

/// 构建无长度的 spinner 样式（用于不定长操作）。
fn spinner_style() -> ProgressStyle {
    ProgressStyle::default_spinner()
        .template("{spinner:.green} {msg}")
        .unwrap()
}

/// 从 YAML 文件读取配置并执行。
pub fn run_pipeline(yaml_path: &Path) -> Result<(), PipelineError> {
    let content = std::fs::read_to_string(yaml_path)?;
    let config: PipelineConfig = serde_yaml::from_str(&content)?;

    if config.version != "1.0" {
        return Err(PipelineError::Config(format!(
            "不支持的语义版本: {}，仅支持 1.0",
            config.version
        )));
    }

    if let Some(ref name) = config.name {
        eprintln!("管道: {name}");
    }

    // 大文件优化：设置全局环境变量
    if let Some(ref temp_dir) = config.execution.temp_dir {
        unsafe { std::env::set_var("POLARS_TEMP_DIR", temp_dir); }
        eprintln!("临时目录: {temp_dir}");
    }
    if let Some(n) = config.execution.n_threads {
        unsafe { std::env::set_var("POLARS_MAX_THREADS", n.to_string()); }
        if let Err(e) = rayon::ThreadPoolBuilder::new()
            .num_threads(n)
            .build_global()
        {
            eprintln!("  注意: 全局线程池已初始化，忽略线程数设置 ({e})");
        } else {
            eprintln!("线程数: {n}");
        }
    }
    if config.execution.low_memory {
        eprintln!("低内存模式: 已启用");
    }

    let mode = match config.execution.mode.as_str() {
        "eager" => ExecutionMode::Eager,
        "lazy" => ExecutionMode::Lazy,
        "streaming" => ExecutionMode::Streaming,
        other => {
            return Err(PipelineError::Config(format!(
                "未知执行模式: '{}'，支持 lazy / eager / streaming",
                other
            )))
        }
    };
    eprintln!("执行模式: {mode:?}");

    let runtime_cfg = RuntimeConfig::from_exec_config(&config.execution);

    if let Some(ref tasks) = config.tasks {
        if !tasks.is_empty() {
            return run_multi_task(tasks, &config, mode, runtime_cfg);
        }
    }

    if !config.pipeline.is_empty() {
        return run_single_pipeline(&config.pipeline, &config, mode, runtime_cfg);
    }

    Err(PipelineError::Config(
        "配置中既没有 tasks 也没有 pipeline 步骤".into(),
    ))
}

/// 执行单个 pipeline（向后兼容）。
fn run_single_pipeline(
    steps: &[crate::config::Step],
    config: &PipelineConfig,
    mode: ExecutionMode,
    runtime_cfg: RuntimeConfig,
) -> Result<(), PipelineError> {
    let mut ctx = Context::new(mode, runtime_cfg);
    ctx.init_config(config.datasets.as_ref(), config.schemas.as_ref());
    load_global_datasets(&mut ctx, config, mode)?;

    let pb = ProgressBar::new(steps.len() as u64);
    pb.set_style(progress_style());
    pb.set_message("准备执行...");

    let result = execute_steps(steps, &mut ctx, Some(&pb));

    pb.finish_with_message("流水线执行完成");
    eprintln!("  数据集: {:?}", ctx.list_datasets());

    // 清理临时文件（无论成功失败）
    ctx.cleanup_temp_files();

    result
}

/// 执行多任务模式：按序执行每个任务，任务完成后发布输出供后续任务引用。
fn run_multi_task(
    tasks: &[crate::config::TaskConfig],
    config: &PipelineConfig,
    mode: ExecutionMode,
    runtime_cfg: RuntimeConfig,
) -> Result<(), PipelineError> {
    let mut ctx = Context::new(mode, runtime_cfg);
    ctx.init_config(config.datasets.as_ref(), config.schemas.as_ref());

    // 加载全局数据集
    let load_result = load_global_datasets(&mut ctx, config, mode);

    // 使用 MultiProgress 让两层进度条不互相干扰
    let mp = MultiProgress::new();

    // 外层：任务进度（仅统计启用的任务）
    let enabled_count = tasks.iter().filter(|t| t.enable).count();
    let task_pb = mp.add(ProgressBar::new(enabled_count as u64));
    task_pb.set_style(progress_style());
    task_pb.set_message("准备执行任务...");

    let result = (|| -> Result<(), PipelineError> {
        load_result?;

        for task in tasks.iter() {
            if !task.enable {
                eprintln!("  ⏭ 任务 '{}' 已禁用，跳过", task.name);
                continue;
            }

            let desc = task
                .description
                .as_deref()
                .unwrap_or(task.name.as_str());
            task_pb.set_message(format!("任务: {} ({})", task.name, desc));

            ctx.set_current_task(&task.name);

            // 内层：该任务的步骤进度
            let step_pb = mp.insert_before(&task_pb, ProgressBar::new(task.pipeline.len() as u64));
            step_pb.set_style(progress_style());
            step_pb.set_message(format!("步骤 0/{}", task.pipeline.len()));

            execute_steps(&task.pipeline, &mut ctx, Some(&step_pb))?;

            step_pb.finish_with_message(format!("任务 {} 完成", task.name));

            ctx.publish_task_outputs();
            task_pb.inc(1);
        }

        task_pb.finish_with_message("全部任务执行完成");
        eprintln!("  全局输出: {:?}", ctx.list_task_outputs());
        Ok(())
    })();

    // 清理临时文件（无论成功失败）
    ctx.cleanup_temp_files();

    result
}

/// 执行步骤列表。若传入进度条，每步完成后更新。
fn execute_steps(
    steps: &[crate::config::Step],
    ctx: &mut Context,
    pb: Option<&ProgressBar>,
) -> Result<(), PipelineError> {
    for (i, step) in steps.iter().enumerate() {
        let op_name = step.operation.as_str();
        let desc = step
            .id
            .as_deref()
            .or(step.description.as_deref())
            .unwrap_or(op_name);

        if let Some(pb) = pb {
            pb.set_message(format!("{}/{} {}", i + 1, steps.len(), desc));
        }

        operations::execute_step(step, ctx)?;

        // 若启用了临时文件模式，将结果物化到磁盘并释放内存
        ctx.dump_last_to_temp()?;

        if let Some(pb) = pb {
            pb.inc(1);
        }
    }
    Ok(())
}

/// 加载全局预声明数据集。
fn load_global_datasets(
    ctx: &mut Context,
    config: &PipelineConfig,
    mode: ExecutionMode,
) -> Result<(), PipelineError> {
    if let Some(ref datasets) = config.datasets {
        let pb = ProgressBar::new_spinner();
        pb.set_style(spinner_style());
        for (name, def) in datasets {
            pb.set_message(format!("加载全局数据集 '{}': {}", name, def.path));
            let ds = operations::read::read_dataset(
                def,
                &config.schemas,
                mode,
                ctx.runtime_config(),
            )?;
            ctx.store(name.clone(), ds);
        }
        pb.finish_with_message("全局数据集加载完成");
    }
    Ok(())
}
