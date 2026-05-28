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
//!
//! 新增功能（v0.7.0）：
//! - dry-run 模拟运行模式
//! - 断点续跑（checkpoint）
//! - CLI 参数覆盖执行模式 / 日志级别 / 日志文件
//! - 步骤耗时和行数统计


use sha2::{Digest, Sha256};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::Instant;

use elephant_interface::config::PipelineConfig;
use crate::context::{Context, RuntimeConfig};
use elephant_interface::error::PipelineError;
use elephant_interface::CliRunArgs;
use crate::operations;
use rayon::prelude::*;
use polars::prelude::{col, CsvWriter, DataFrame, Expr, IntoLazy, JoinType, LazyFrame, ParquetWriteOptions, ParquetWriter, SerWriter};
use polars::prelude::PlSmallStr;

// ── Checkpoint 相关 ──

/// Checkpoint 文件结构。
#[derive(serde::Serialize, serde::Deserialize, Debug)]
struct Checkpoint {
    /// Schema 版本（向前兼容）。
    schema_version: u32,
    /// YAML 文件的 SHA256 哈希，用于检测配置变更。
    yaml_sha256: String,
    /// 已完成步骤的索引列表（单 pipeline 模式）。
    completed_steps: Vec<usize>,
    /// 已完成任务的名称列表（多任务模式）。
    task_completed: Vec<String>,
    /// 上次运行时间戳。
    last_run: String,
}

/// 计算 YAML 文件内容的 SHA256 哈希。
fn compute_yaml_hash(yaml_path: &Path) -> Result<String, PipelineError> {
    let content = std::fs::read_to_string(yaml_path)?;
    let mut hasher = Sha256::new();
    hasher.update(content.as_bytes());
    let hash = hasher.finalize();
    Ok(format!("{:x}", hash))
}

/// 获取 checkpoint 文件路径（与 YAML 同目录下的 .pipeline_checkpoint.json）。
fn checkpoint_path(yaml_path: &Path) -> PathBuf {
    let parent = yaml_path.parent().unwrap_or_else(|| Path::new("."));
    let stem = yaml_path
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or("pipeline");
    parent.join(format!(".{}_checkpoint.json", stem))
}

/// 加载 checkpoint，如果 YAML 哈希匹配则返回，否则返回 None。
fn load_checkpoint(yaml_path: &Path) -> Option<Checkpoint> {
    let cp_path = checkpoint_path(yaml_path);
    let content = std::fs::read_to_string(&cp_path).ok()?;
    let cp: Checkpoint = serde_json::from_str(&content).ok()?;
    let current_hash = compute_yaml_hash(yaml_path).ok()?;
    if cp.yaml_sha256 == current_hash {
        Some(cp)
    } else {
        None
    }
}

/// 写入 checkpoint 文件。
fn save_checkpoint(yaml_path: &Path, cp: &Checkpoint) -> Result<(), PipelineError> {
    let cp_path = checkpoint_path(yaml_path);
    let content = serde_json::to_string_pretty(cp).map_err(|e| {
        PipelineError::Config(format!("序列化 checkpoint 失败: {e}"))
    })?;
    let mut file = std::fs::File::create(&cp_path)?;
    file.write_all(content.as_bytes())?;
    Ok(())
}

// ── Dry-run ──

/// Dry-run 模式：仅解析配置、验证合法性、打印步骤概览。
fn dry_run_pipeline(config: &PipelineConfig) -> Result<(), PipelineError> {
    if config.version != "1.0" {
        return Err(PipelineError::Config(format!(
            "不支持的语义版本: {}，仅支持 1.0",
            config.version
        )));
    }

    println!("══════════════════════════════════════════");
    if let Some(ref name) = config.name {
        println!("  管道名称: {name}");
    }
    if let Some(ref desc) = config.description {
        println!("  描述: {desc}");
    }
    println!("  版本: {}", config.version);

    // 打印数据集
    if let Some(ref datasets) = config.datasets {
        println!("\n── 预声明数据集 ──");
        for (name, def) in datasets {
            let comp = def.compression.as_deref().unwrap_or("无");
            let glob = if def.glob { "✓" } else { "✗" };
            println!("  {name}: {} (压缩: {comp}, glob: {glob})", def.path);
        }
    }

    // 打印 schema
    if let Some(ref schemas) = config.schemas {
        println!("\n── 全局 Schema ──");
        for (name, cols) in schemas {
            let col_list: Vec<String> = cols.iter().map(|(k, v)| format!("{k}: {v}")).collect();
            println!("  {name}: [{}]", col_list.join(", "));
        }
    }

    // 打印流水线步骤
    if !config.pipeline.is_empty() {
        println!("\n── 流水线步骤（单 pipeline 模式）──");
        print_steps_overview(&config.pipeline);
    }

    // 打印多任务
    if let Some(ref tasks) = config.tasks {
        if !tasks.is_empty() {
            println!("\n── 多任务模式（{} 个任务）──", tasks.len());
            for task in tasks {
                let status = if task.enable { "启用" } else { "禁用" };
                let desc = task
                    .description
                    .as_deref()
                    .unwrap_or("-");
                println!("\n  任务: {} [{}] ({})", task.name, status, desc);
                print_steps_overview(&task.pipeline);
            }
        }
    }

    // 打印执行配置
    println!("\n── 执行配置 ──");
    println!("  CSV 读取块大小: {}", config.execution.read_chunk_size);
    if let Some(ref td) = config.execution.temp_dir {
        println!("  临时目录: {td}");
    }
    if config.execution.low_memory {
        println!("  低内存模式: 启用");
    }
    if let Some(n) = config.execution.n_threads {
        println!("  线程数: {n}");
    }
    if let Some(ref lf) = config.execution.log_file {
        println!("  日志文件: {lf}");
    }
    println!("  日志级别: {}", config.execution.log_level);
    if config.execution.use_temp_files {
        println!("  临时文件模式: 启用");
    }

    println!("\n══════════════════════════════════════════");
    println!("  ✓ 配置验证通过（dry-run，未执行实际操作）");
    Ok(())
}

/// 打印步骤概览（用于 dry-run）。
fn print_steps_overview(steps: &[elephant_interface::config::Step]) {
    let _pipeline_start = Instant::now();
    for (i, step) in steps.iter().enumerate() {
        let op = &step.operation;
        let id = step
            .id
            .as_deref()
            .or(step.description.as_deref())
            .unwrap_or(op);
        let input = step.input.as_deref().unwrap_or("(上一步)");
        let alias = step.alias.as_deref().unwrap_or("(自动)");
        println!("    {:>2}. [{op}] {id}", i + 1);
        println!("        输入: {input} → 输出: {alias}");
    }
}

// ── 主执行逻辑 ──

/// 从 YAML 文件读取配置并执行。
pub fn run_pipeline(yaml_path: &Path, cli_args: &CliRunArgs) -> Result<(), PipelineError> {
    let content = std::fs::read_to_string(yaml_path)?;
    run_pipeline_from_str(&content, cli_args)
}

/// 从 YAML 字符串执行流水线（库调用入口）。
/// 获取错误的进程退出码。
pub fn get_error_code(e: &elephant_interface::error::PipelineError) -> i32 {
    e.exit_code()
}

pub fn run_pipeline_from_str(yaml: &str, cli_args: &CliRunArgs) -> Result<(), PipelineError> {
    let yaml_path = std::path::Path::new("(inline)");
    let config: PipelineConfig = serde_yaml::from_str(yaml)?;

    // ── dry-run 模式 ──
    if cli_args.dry_run {
        return dry_run_pipeline(&config);
    }

    if config.version != "1.0" {
        return Err(PipelineError::Config(format!(
            "不支持的语义版本: {}，仅支持 1.0",
            config.version
        )));
    }

    if let Some(ref name) = config.name {
        eprintln!("管道: {name}");
    }

    // ── 大文件优化：设置全局环境变量 ──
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

    // ── 参数优先级: CLI > 环境变量 > YAML > 默认 ──
    let env_log_level = std::env::var("ELEPHANT_LOG_LEVEL").ok();
    let env_log_file = std::env::var("ELEPHANT_LOG_FILE").ok();

    let effective_log_level = cli_args
        .log_level
        .as_deref()
        .or(env_log_level.as_deref())
        .unwrap_or(config.execution.log_level.as_str());
    let effective_log_file = cli_args.log_file.as_deref()
        .or(env_log_file.as_deref())
        .or(config.execution.log_file.as_deref());

    // 构建 RuntimeConfig，应用 CLI 覆盖
    let mut runtime_cfg = RuntimeConfig::from_exec_config(&config.execution);
    if cli_args.log_level.is_some() {
        runtime_cfg.log_level = effective_log_level.to_string();
    }
    if cli_args.log_file.is_some() {
        runtime_cfg.log_file = effective_log_file.map(|s| s.to_string());
    }

    // ── 断点续跑：加载 checkpoint ──
    let checkpoint = if cli_args.resume {
        let cp = load_checkpoint(yaml_path);
        if let Some(ref cp) = cp {
            eprintln!(
                "断点续跑: 已完成 {} 个步骤，{} 个任务（上次: {}）",
                cp.completed_steps.len(),
                cp.task_completed.len(),
                cp.last_run
            );
        } else {
            eprintln!("断点续跑: 未找到有效 checkpoint，将从头执行");
        }
        cp
    } else {
        None
    };

    // ── 执行 ──
    let result = if let Some(ref tasks) = config.tasks {
        if !tasks.is_empty() {
            run_multi_task(tasks, &config, runtime_cfg, checkpoint.as_ref(), yaml_path)
        } else {
            run_single(
                &config.pipeline,
                &config,
                runtime_cfg,
                checkpoint.as_ref(),
                yaml_path,
            )
        }
    } else if !config.pipeline.is_empty() {
        run_single(
            &config.pipeline,
            &config,
            runtime_cfg,
            checkpoint.as_ref(),
            yaml_path,
        )
    } else {
        Err(PipelineError::Config(
            "配置中既没有 tasks 也没有 pipeline 步骤".into(),
        ))
    };

    result
}

/// 执行单个 pipeline。
fn run_single(
    steps: &[elephant_interface::config::Step],
    config: &PipelineConfig,
    runtime_cfg: RuntimeConfig,
    checkpoint: Option<&Checkpoint>,
    yaml_path: &Path,
) -> Result<(), PipelineError> {
    let mut ctx = Context::new(runtime_cfg.clone());
    ctx.init_config(config.datasets.as_ref(), config.schemas.as_ref());

    // v0.13.x: 统一临时目录
    let temp_root = runtime_cfg.temp_dir.as_ref()
        .map(std::path::PathBuf::from)
        .unwrap_or_else(std::env::temp_dir)
        .join(format!("elephant_{}", std::process::id()));
    let _ = std::fs::create_dir_all(&temp_root);
    ctx.set_temp_root(temp_root);

    load_global_datasets(&mut ctx, config)?;

    let skipped: Vec<usize> = checkpoint
        .map(|cp| cp.completed_steps.clone())
        .unwrap_or_default();

    let result = execute_steps(steps, &mut ctx, &skipped, yaml_path, checkpoint);

    eprintln!("  数据集: {:?}", ctx.list_datasets());
    ctx.cleanup_temp();
    result
}

/// 执行多任务模式。
fn run_multi_task(
    tasks: &[elephant_interface::config::TaskConfig],
    config: &PipelineConfig,
    runtime_cfg: RuntimeConfig,
    checkpoint: Option<&Checkpoint>,
    yaml_path: &Path,
) -> Result<(), PipelineError> {
    let mut ctx = Context::new(runtime_cfg);
    ctx.init_config(config.datasets.as_ref(), config.schemas.as_ref());

    let load_result = load_global_datasets(&mut ctx, config);

    let task_completed: Vec<String> = checkpoint
        .map(|cp| cp.task_completed.clone())
        .unwrap_or_default();
    let step_completed: Vec<usize> = checkpoint
        .map(|cp| cp.completed_steps.clone())
        .unwrap_or_default();

    let result = (|| -> Result<(), PipelineError> {
        load_result?;

        for task in tasks.iter() {
            if !task.enable {
                eprintln!("  ⏭ 任务 '{}' 已禁用，跳过", task.name);
                continue;
            }

            if task_completed.contains(&task.name) {
                eprintln!("  ⏭ 任务 '{}' 已完成（断点续跑），跳过", task.name);
                continue;
            }

            ctx.set_current_task(&task.name);

            execute_steps(
                &task.pipeline,
                &mut ctx,
                &step_completed,
                yaml_path,
                checkpoint,
            )?;

            ctx.publish_task_outputs();

            save_task_checkpoint(yaml_path, &task.name, checkpoint)?;
        }

        eprintln!("  全局输出: {:?}", ctx.list_task_outputs());
        Ok(())
    })();

    ctx.cleanup_temp();
    result
}

/// 对上下文中最新的数据集应用列筛选。
fn apply_column_filter(ctx: &mut Context, cols: &[String]) -> Result<(), PipelineError> {
    if let Ok(ds) = ctx.last() {
        match ds {
            crate::context::Dataset::Eager(df) => {
                let col_names: Vec<&str> = cols.iter().map(|c| c.as_str()).collect();
                let filtered = df
                    .select(col_names)
                    .map_err(PipelineError::Polars)?;
                let last_alias = ctx.last_alias().unwrap_or_else(|| "last".into());
                ctx.store(last_alias, crate::context::Dataset::Eager(filtered));
            }
            crate::context::Dataset::Lazy(lf) => {
                let select_exprs: Vec<Expr> = cols
                    .iter()
                    .map(|c| col(PlSmallStr::from(c.as_str())))
                    .collect();
                let filtered = lf.clone().select(&select_exprs);
                let last_alias = ctx.last_alias().unwrap_or_else(|| "last".into());
                ctx.store(last_alias, crate::context::Dataset::Lazy(filtered));
            }
        }
    }
    Ok(())
}

/// 解析 join 键表达式（配对 join 复用）。
fn resolve_join_keys(step: &elephant_interface::config::Step) -> (Vec<Expr>, Vec<Expr>) {
    if let Some(ref on_cols) = step.on {
        let on: Vec<Expr> = on_cols.iter().map(|c| col(c.as_str())).collect();
        (on.clone(), on)
    } else {
        let left_on: Vec<Expr> = step.left_on.as_ref()
            .map(|v| v.iter().map(|c| col(c.as_str())).collect())
            .unwrap_or_default();
        let right_on: Vec<Expr> = step.right_on.as_ref()
            .map(|v| v.iter().map(|c| col(c.as_str())).collect())
            .unwrap_or_default();
        (left_on, right_on)
    }
}

/// 执行步骤列表。若传入进度条，每步完成后更新。
/// `skipped` 为断点续跑中应跳过的步骤索引列表。
fn execute_steps(
    steps: &[elephant_interface::config::Step],
    ctx: &mut Context,
    skipped: &[usize],
    yaml_path: &Path,
    checkpoint: Option<&Checkpoint>,
) -> Result<(), PipelineError> {
    ctx.logger.info(&format!(
        "═══ Pipeline start: {} steps ═══",
        steps.len(),
    ));

    let _pipeline_start = Instant::now();
    for (i, step) in steps.iter().enumerate() {
        let op_name = step.operation.as_str();
        let desc = step
            .id
            .as_deref()
            .or(step.description.as_deref())
            .unwrap_or(op_name);

        // 断点续跑：跳过已完成步骤
        if skipped.contains(&i) {
            ctx.logger.info(&format!(
                "  ⏭ 步骤 {}/{} ({}) 已完成，跳过",
                i + 1,
                steps.len(),
                desc
            ));
            continue;
        }

        let step_start = Instant::now();
        ctx.logger.info(&format!("开始步骤 {}/{}: {} [{}]", i + 1, steps.len(), desc, op_name));
        ctx.logger.debug(&format!("  步骤详情: {:?}", step));

        // v0.13.0: FileSet 路径 — 拦截 read/stateless/write 替代 shard 引擎
        if op_name == "read" {
            crate::operations::execute_step(step, ctx)?;
            ctx.logger.debug(&format!("  read ok ({:.0}ms)", step_start.elapsed().as_millis()));
            if let Some(ref source) = step.source {
                let total_bytes = std::fs::metadata(&source.path)
                    .map(|m| m.len()).unwrap_or(0);
                let n_shards = crate::hash_shard::compute_shard_count(
                    total_bytes, rayon::current_num_threads(),
                    ctx.runtime_config().shard_size_mb,
                );
                if n_shards > 1 {
                    let temp_dir = ctx.step_temp_dir("hash_shard");
                    let _ = std::fs::create_dir_all(&temp_dir);
                    let shard_by_keys = step.shard_by.as_ref();
                    ctx.logger.info(&format!(
                        "  shard: {} files ({}, {}MB src)",
                        n_shards,
                        shard_by_keys
                            .map(|k| format!("hash key={:?}", k))
                            .unwrap_or_else(|| "hash key=all columns".into()),
                        total_bytes / 1024 / 1024
                    ));
                    let shard_result = crate::hash_shard::hash_shard_csv(
                        std::path::Path::new(&source.path),
                        shard_by_keys.map(|v| v.as_slice()),
                        n_shards,
                        &temp_dir,
                    );
                    let mut fs = shard_result?;
                    // 标记分片键用于 join 预分片优化
                    if let Some(keys) = shard_by_keys {
                        fs.shard_key = Some(keys.clone());
                    }
                    ctx.logger.info(&format!("  shard done: {} files", fs.len()));
                    let alias = step.alias.clone().unwrap_or_else(|| "_shard".into());
                    ctx.store_file_set(alias, fs.clone());
                    ctx.set_files(fs);
                }
            }
        } else if op_name == "write" {
            if let Some(fs) = ctx.take_files() {
                let target = step.target.as_ref()
                    .ok_or_else(|| PipelineError::MissingField("write 缺少 target".into()))?;
                let resolved = ctx.resolve_path_template(&target.path);
                if let Some(parent) = std::path::Path::new(&resolved).parent() {
                    std::fs::create_dir_all(parent)?;
                }
                let concat_lf = fs.concat_all()?;
                let concat_lf = if let Some(ref cols) = step.input_columns {
                    let exprs: Vec<Expr> = cols.iter().map(|c| col(c.as_str())).collect();
                    concat_lf.select(&exprs)
                } else { concat_lf };
                concat_lf.with_streaming(true)
                    .sink_parquet(&resolved, ParquetWriteOptions::default(), None)
                    .map_err(PipelineError::Polars)?;
                ctx.logger.info(&format!("  write: {} files → {} ({:.0}ms)", fs.len(), resolved, step_start.elapsed().as_millis() as f64));
                let n_clean = fs.len();
                for f in fs.files() { let _ = std::fs::remove_file(f); }
                ctx.logger.debug(&format!("  cleanup: {} temp files removed", n_clean));
                let alias = step.alias.clone().unwrap_or_else(|| "step_out".into());
                ctx.store(alias, crate::context::Dataset::Eager(DataFrame::empty()));
            } else {
                crate::operations::execute_step(step, ctx)?;
            }
        } else if let Some(fs) = ctx.take_files() {
            // v0.13.0: 算子分发
            let is_file_op = matches!(op_name,
                "filter" | "cast" | "transform" | "rename" | "fill_null"
                | "sort" | "with_columns" | "sample"
                | "dedup" | "group_by" | "join" | "group_apply"
            );
            let is_lazy_op = matches!(op_name, "union" | "collect");

            let input_cols = step.input_columns.clone();
            let output_cols = step.output_columns.clone();

            // v0.16.0: join 配对优化 — 双方 FileSet 同 shard_key 时逐对 join
            let mut paired_handled = false;
            if op_name == "join" && fs.shard_key.is_some() {
                let paired_opt = ctx.find_paired_file_set(fs.shard_key.as_ref().unwrap()).cloned();
                if let Some(paired) = paired_opt {
                    if paired.len() == fs.len() {
                        let (left_on, right_on) = resolve_join_keys(step);
                        let how = step.how.as_deref().unwrap_or("left");
                        let suffix = step.suffix.clone().unwrap_or_else(|| "_right".into());
                        let temp_dir = ctx.step_temp_dir("join_paired");
                        let _ = std::fs::create_dir_all(&temp_dir);
                        let n_threads = step.threads.unwrap_or_else(|| rayon::current_num_threads());
                        let files_ref: Vec<(usize, PathBuf, PathBuf)> = fs.files().iter()
                            .zip(paired.files().iter())
                            .enumerate()
                            .map(|(i, (l, r))| (i, l.clone(), r.clone())).collect();

                        let results: Vec<Result<PathBuf, PipelineError>> = files_ref.par_iter().map(|(fi, left_path, right_path)| {
                            let left_lf = LazyFrame::scan_parquet(
                                &left_path.to_string_lossy().to_string(), Default::default(),
                            ).map_err(PipelineError::Polars)?;
                            let left_lf = if let Some(ref cols) = input_cols {
                                let exprs: Vec<Expr> = cols.iter().map(|c| col(c.as_str())).collect();
                                left_lf.select(&exprs)
                            } else { left_lf };
                            let right_lf = LazyFrame::scan_parquet(
                                &right_path.to_string_lossy().to_string(), Default::default(),
                            ).map_err(PipelineError::Polars)?;
                            let joined = left_lf.join_builder()
                                .with(right_lf)
                                .left_on(left_on.clone()).right_on(right_on.clone())
                                .how(match how { "inner" => JoinType::Inner, "outer"|"full" => JoinType::Full, "cross" => JoinType::Cross, _ => JoinType::Left })
                                .suffix(suffix.clone())
                                .finish();
                            let out = temp_dir.join(format!("part_{:04}.parquet", fi));
                            let out_s = out.to_string_lossy().to_string();
                            let lf_to_sink = if let Some(ref cols) = output_cols {
                                let exprs: Vec<Expr> = cols.iter().map(|c| col(c.as_str())).collect();
                                joined.select(&exprs)
                            } else { joined };
                            lf_to_sink.with_streaming(true)
                                .sink_parquet(&out_s, ParquetWriteOptions::default(), None)
                                .map_err(PipelineError::Polars)?;
                            Ok(out)
                        }).collect();
                        let mut new_files: Vec<PathBuf> = Vec::with_capacity(results.len());
                        for r in results { new_files.push(r?); }
                        ctx.logger.info(&format!("  join_paired: {}×{}→{} files, {} th, key={:?}", fs.len(), paired.len(), new_files.len(), n_threads, fs.shard_key.as_ref().unwrap()));
                        // 清理左方分片文件 + 配对右方分片文件（都是临时文件）
                        for f in fs.files().iter().chain(paired.files().iter()) {
                            let _ = std::fs::remove_file(f);
                        }
                        ctx.set_files(crate::file_set::FileSet::new(new_files));
                        ctx.store(step.alias.clone().unwrap_or_else(|| "step_out".into()), crate::context::Dataset::Eager(DataFrame::empty()));
                        paired_handled = true;
                    }
                }
            }
            if paired_handled { continue; }

            if is_file_op && fs.len() > 0 {
                let n_threads = step.threads.unwrap_or_else(|| rayon::current_num_threads());
                let temp_dir = ctx.step_temp_dir(op_name);
                let _ = std::fs::create_dir_all(&temp_dir);
                let files_ref: Vec<(usize, PathBuf)> = fs.files().iter()
                    .enumerate().map(|(i, p)| (i, p.clone())).collect();

                let results: Vec<Result<PathBuf, PipelineError>> = if op_name == "transform" {
                    // v0.14.1: transform 流式路径 —— scan → build expressions → sink（不 collect）
                    files_ref.par_iter().map(|(fi, file)| {
                        let lf = LazyFrame::scan_parquet(
                            &file.to_string_lossy().to_string(), Default::default(),
                        ).map_err(PipelineError::Polars)?;
                        let mut transformed = crate::operations::transform::build_streaming_lf(lf, step)?;
                        if let Some(ref cols) = output_cols {
                            let exprs: Vec<Expr> = cols.iter().map(|c| col(c.as_str())).collect();
                            transformed = transformed.select(&exprs);
                        }
                        // collect 后写 parquet 确保 output_columns 不丢列
                        let out = temp_dir.join(format!("part_{:04}.parquet", fi));
                        let mut file = std::fs::File::create(&out).map_err(PipelineError::Io)?;
                        ParquetWriter::new(&mut file)
                            .finish(&mut transformed.collect().map_err(PipelineError::Polars)?)
                            .map_err(PipelineError::Polars)?;
                        Ok(out)
                    }).collect()
                } else {
                    files_ref.par_iter().map(|(fi, file)| {
                        let lf = LazyFrame::scan_parquet(
                            &file.to_string_lossy().to_string(), Default::default(),
                        ).map_err(PipelineError::Polars)?;
                        let lf = if let Some(ref cols) = input_cols {
                            let exprs: Vec<Expr> = cols.iter().map(|c| col(c.as_str())).collect();
                            lf.select(&exprs)
                        } else { lf };
                        let mut mini = ctx.fork_for_shard_lazy(lf)?;
                        crate::operations::execute_step(step, &mut mini)?;
                        let out = temp_dir.join(format!("part_{:04}.parquet", fi));
                        let out_s = out.to_string_lossy().to_string();
                        let lf_to_sink = match mini.last()? {
                            crate::context::Dataset::Eager(df) => {
                                let mut lf = df.clone().lazy();
                                if let Some(ref cols) = output_cols {
                                    let exprs: Vec<Expr> = cols.iter().map(|c| col(c.as_str())).collect();
                                    lf = lf.select(&exprs);
                                }
                                lf
                            }
                            crate::context::Dataset::Lazy(lf) => {
                                let mut lf = lf.clone();
                                if let Some(ref cols) = output_cols {
                                    let exprs: Vec<Expr> = cols.iter().map(|c| col(c.as_str())).collect();
                                    lf = lf.select(&exprs);
                                }
                                lf
                            }
                        };
                        lf_to_sink.with_streaming(true)
                            .sink_parquet(&out_s, ParquetWriteOptions::default(), None)
                            .map_err(PipelineError::Polars)?;
                        Ok(out)
                    }).collect()
                };
                let mut new_files: Vec<PathBuf> = Vec::with_capacity(results.len());
                let n_in = fs.len();
                for r in results { new_files.push(r?); }
                ctx.logger.info(&format!("  {}: {}→{} files, {} th ({:.0}ms)", op_name, n_in, new_files.len(), n_threads, step_start.elapsed().as_millis() as f64));
                ctx.set_files(crate::file_set::FileSet::new(new_files));
                let alias = step.alias.clone().unwrap_or_else(|| "step_out".into());
                ctx.store(alias, crate::context::Dataset::Eager(DataFrame::empty()));
            } else if is_lazy_op {
                if op_name == "collect" && step.shard_by.is_some() {
                    let temp_dir = ctx.step_temp_dir("collect_reshard");
                    let _ = std::fs::create_dir_all(&temp_dir);
                    // 合并所有分片 → 重新分片
                    let concat_lf = fs.concat_all()?;
                    let df = concat_lf.collect().map_err(PipelineError::Polars)?;
                    let shard_keys = step.shard_by.clone().unwrap();
                    let n_shards = crate::hash_shard::compute_shard_count(
                        df.height() as u64 * 256, rayon::current_num_threads(),
                        ctx.runtime_config().shard_size_mb,
                    );
                    // 写入临时 CSV 用于 hash_shard
                    let tmp_csv = temp_dir.join("_resbard.csv");
                    let mut file = std::fs::File::create(&tmp_csv).map_err(PipelineError::Io)?;
                    CsvWriter::new(&mut file)
                        .include_header(true)
                        .finish(&mut df.clone())
                        .map_err(PipelineError::Polars)?;
                    let new_fs = crate::hash_shard::hash_shard_csv(
                        &tmp_csv, Some(&shard_keys), n_shards.max(2).min(1024), &temp_dir,
                    )?;
                    ctx.logger.info(&format!(
                        "  collect reshard: {} fields → {} files",
                        shard_keys.len(), new_fs.len()
                    ));
                    ctx.set_files(new_fs);
                } else {
                    // union/collect 惰性标记：保持 FileSet 不变
                    ctx.set_files(fs);
                    ctx.logger.info(&format!("  {}: lazy marker", op_name));
                }
                let alias = step.alias.clone().unwrap_or_else(|| "step_out".into());
                ctx.store(alias, crate::context::Dataset::Eager(DataFrame::empty()));
            }
        } else {
            crate::operations::execute_step(step, ctx)?;
        }

        // input_columns / output_columns：write 操作在 FileSet 路径自行处理
        if step.operation != "write" {
            if let Some(ref cols) = step.input_columns {
                apply_column_filter(ctx, cols)?;
            }
        }
        if let Some(ref cols) = step.output_columns {
            apply_column_filter(ctx, cols)?;
        }

        let elapsed = step_start.elapsed();

        // 获取输出行数
        let row_count = ctx.last().ok().and_then(|ds| match ds {
            crate::context::Dataset::Eager(df) => Some(df.height()),
            _ => None,
        });

        let elapsed_str = format!("{:.2}s", elapsed.as_secs_f64());
        let row_str = row_count
            .map(|n| format!(", {} 行", n))
            .unwrap_or_default();
        ctx.logger.info(&format!(
            "  完成步骤 {}/{}: {} ({} {}{})",
            i + 1,
            steps.len(),
            desc,
            elapsed_str,
            op_name,
            row_str
        ));

        // 断点续跑：保存步骤完成状态
        save_step_checkpoint(yaml_path, i, checkpoint)?;
    }
    ctx.logger.info("═══════════════════════════════════");
    ctx.logger.info(&format!("  汇总: {} 步骤, 总耗时 {:.2}s", steps.len(), _pipeline_start.elapsed().as_secs_f64()));
    ctx.logger.info("═══════════════════════════════════");
    Ok(())
}

/// 保存单步骤 checkpoint。
fn save_step_checkpoint(
    yaml_path: &Path,
    step_index: usize,
    checkpoint: Option<&Checkpoint>,
) -> Result<(), PipelineError> {
    let cp = match checkpoint {
        Some(cp) => cp,
        None => return Ok(()),
    };
    let mut new_cp = Checkpoint {
        schema_version: 1,
        yaml_sha256: cp.yaml_sha256.clone(),
        completed_steps: cp.completed_steps.clone(),
        task_completed: cp.task_completed.clone(),
        last_run: chrono_now(),
    };
    if !new_cp.completed_steps.contains(&step_index) {
        new_cp.completed_steps.push(step_index);
        new_cp.completed_steps.sort_unstable();
    }
    save_checkpoint(yaml_path, &new_cp)
}

/// 保存任务完成 checkpoint（多任务模式）。
fn save_task_checkpoint(
    yaml_path: &Path,
    task_name: &str,
    checkpoint: Option<&Checkpoint>,
) -> Result<(), PipelineError> {
    let cp = match checkpoint {
        Some(cp) => cp,
        None => return Ok(()),
    };
    let mut new_cp = Checkpoint {
        schema_version: 1,
        yaml_sha256: cp.yaml_sha256.clone(),
        completed_steps: cp.completed_steps.clone(),
        task_completed: cp.task_completed.clone(),
        last_run: chrono_now(),
    };
    if !new_cp.task_completed.contains(&task_name.to_string()) {
        new_cp.task_completed.push(task_name.to_string());
    }
    save_checkpoint(yaml_path, &new_cp)
}

/// 获取当前时间的简化字符串。
fn chrono_now() -> String {
    let t = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    let secs = t.as_secs();
    let h = (secs / 3600) % 24 + 8;
    let m = (secs / 60) % 60;
    let s = secs % 60;
    // UTC+8 北京时间
    format!("{:02}:{:02}:{:02}", h, m, s)
}

/// 加载全局预声明数据集。
fn load_global_datasets(
    ctx: &mut Context,
    config: &PipelineConfig,
) -> Result<(), PipelineError> {
    if let Some(ref datasets) = config.datasets {
        for (name, def) in datasets {
            ctx.logger.debug(&format!("加载数据集 '{}': {}", name, def.path));
            let ds = operations::read::read_dataset(
                def,
                &config.schemas,
                ctx.runtime_config(),
            )?;
            ctx.store(name.clone(), ds);
        }
    }
    Ok(())
}
