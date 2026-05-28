//! Dry-run 模式：仅解析配置、验证合法性、打印步骤概览。
//!
//! split from executor.rs (v0.15.1)

use elephant_interface::config::{PipelineConfig, Step};
use elephant_interface::error::PipelineError;

/// Dry-run 模式：仅解析配置、验证合法性、打印步骤概览。
pub fn dry_run_pipeline(config: &PipelineConfig) -> Result<(), PipelineError> {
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
                let desc = task.description.as_deref().unwrap_or("-");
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
fn print_steps_overview(steps: &[Step]) {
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
