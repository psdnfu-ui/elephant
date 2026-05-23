//! write 操作：将数据写入 CSV 文件。
//!
//! 大文件优化：streaming 模式使用 sink_csv 流式写出，
//! 避免 collect() 将全量数据加载到内存。

use indicatif::{ProgressBar, ProgressStyle};
use polars::prelude::*;
use std::fs::File;

use elephant_interface::config::Step;
use elephant_context::context::{Context, Dataset, ExecutionMode};
use elephant_interface::error::PipelineError;
use std::io::Write;
use std::process::Command;

/// 执行 write 操作步骤。
pub fn execute(step: &Step, ctx: &mut Context) -> Result<(), PipelineError> {
    let target = step
        .target
        .as_ref()
        .ok_or_else(|| PipelineError::MissingField("write 操作缺少 target 字段".into()))?;

    // 解析路径模板（group_apply 子 pipeline 中支持 {column} 替换）
    let resolved_path = ctx.resolve_path_template(&target.path);

    // MySQL 写入
    if target.target_type == "mysql" {
        let remote_name = target.remote.as_deref().ok_or_else(|| {
            PipelineError::MissingField("MySQL 写入需要 remote 字段".into())
        })?;
        let table = target.table.as_deref().unwrap_or(&target.path);
        let input = ctx.resolve_input(step.input.as_deref())?;
        let df = input.to_lazy().collect()?;
        let columns: Vec<String> = df.get_column_names().iter().map(|s| s.to_string()).collect();
        let rows: Vec<Vec<String>> = (0..df.height())
            .map(|i| columns.iter().map(|c| format!("{}", df.column(c).unwrap().get(i).unwrap())).collect())
            .collect();
        elephant_storage::remote_io::write_mysql(remote_name, table, &columns, &rows)
            .map_err(|e| PipelineError::Operation(e))?;
        return Ok(());
    }

    // 支持远程写入：先写本地临时文件，再上传
    let (write_path, remote_upload) = if let Some(ref remote_name) = target.remote {
        let tmp = std::env::temp_dir().join(format!("elephant_ul_{}", std::process::id()));
        (tmp.to_string_lossy().to_string(), Some((remote_name.clone(), resolved_path.clone())))
    } else {
        (resolved_path.clone(), None)
    };

    // bash 模式：调用外部脚本处理
    if target.target_type == "bash" {
        return execute_write_bash(step, ctx, target, &write_path);
    }

    let input = ctx.resolve_input(step.input.as_deref())?;

    // 如果指定了 select_columns，先筛选列
    let input = if let Some(ref cols) = step.select_columns {
        if cols.is_empty() {
            input.clone()
        } else {
            let lf = input.to_lazy();
            let exprs: Vec<Expr> = cols.iter().map(|c| col(c.as_str())).collect();
            match ctx.mode {
                ExecutionMode::Eager => Dataset::Eager(lf.select(&exprs).collect()?),
                _ => Dataset::Lazy(lf.select(&exprs)),
            }
        }
    } else {
        input.clone()
    };

    // 如果指定了 output_types，在写入前自动 cast
    let input = if let Some(ref types) = step.output_types {
        if types.is_empty() {
            input.clone()
        } else {
            let mut lf = input.to_lazy();
            for (col_name, type_str) in types {
                if let Some(dtype) = elephant_interface::types::str_to_dtype(type_str) {
                    lf = lf.with_column(col(col_name.as_str()).cast(dtype).alias(col_name.as_str()));
                }
            }
            match ctx.mode {
                ExecutionMode::Eager => Dataset::Eager(lf.collect()?),
                _ => Dataset::Lazy(lf),
            }
        }
    } else {
        input.clone()
    };

    // 确保输出目录存在
    if let Some(parent) = std::path::Path::new(&write_path).parent() {
        std::fs::create_dir_all(parent)?;
    }

    let has_header = target.has_header;
    let sep = target
        .separator
        .as_bytes()
        .first()
        .copied()
        .unwrap_or(b',');

    let spinner_style = ProgressStyle::default_spinner()
        .template("{spinner:.green} {msg}")
        .unwrap();

    match input {
        Dataset::Eager(df) => {
            let pb = ProgressBar::new_spinner();
            pb.set_style(spinner_style);
            pb.set_message(format!("写入 {} 行到 {}", df.height(), write_path));
            let mut file = File::create(&write_path)?;
            let mut df_clone = df.clone();
            CsvWriter::new(&mut file)
                .include_header(has_header)
                .with_separator(sep)
                .finish(&mut df_clone)?;
            pb.finish_with_message(format!("已写入 {}", write_path));
        }
        Dataset::Lazy(lf) => {
            match ctx.mode {
                _ if step.streaming => {
                    let pb = ProgressBar::new_spinner();
                    pb.set_style(spinner_style);
                    pb.set_message(format!("流式写出到 {}", write_path));
                    let sink_opts = CsvWriterOptions {
                        include_header: has_header,
                        ..Default::default()
                    };
                    lf.clone()
                        .with_streaming(true)
                        .sink_csv(&write_path, sink_opts, None)?;
                    pb.finish_with_message(format!("流式输出完成: {}", write_path));
                }
                _ => {
                    let pb = ProgressBar::new_spinner();
                    pb.set_style(spinner_style);
                    pb.set_message(format!("collect & 写入到 {}", write_path));
                    let mut collected = lf.clone().collect()?;
                    let mut file = File::create(&write_path)?;
                    CsvWriter::new(&mut file)
                        .include_header(has_header)
                        .with_separator(sep)
                        .finish(&mut collected)?;
                    pb.finish_with_message(format!(
                        "写入 {} 行到 {}",
                        collected.height(),
                        write_path
                    ));
                }
            }
        }
    }

    // 远程上传
    if let Some((remote_name, remote_path)) = remote_upload {
        elephant_storage::remote_io::upload(&remote_name, std::path::Path::new(&write_path), &remote_path)
            .map_err(|e| PipelineError::Operation(e))?;
        // 清理临时文件
        let _ = std::fs::remove_file(&write_path);
    }

    Ok(())
}

/// bash 模式：将数据写入临时文件，调用外部脚本处理。
fn execute_write_bash(
    step: &Step,
    ctx: &mut Context,
    target: &elephant_interface::config::TargetDef,
    resolved_path: &str,
) -> Result<(), PipelineError> {
    let input = ctx.resolve_input(step.input.as_deref())?;
    let command = target.command.as_ref()
        .ok_or_else(|| PipelineError::MissingField("bash 模式缺少 command".into()))?;

    // 1. 写入临时文件
    let tmp_dir = std::env::temp_dir();
    let src_file = tmp_dir.join(format!("wanxiang_input_{}.csv", std::process::id()));
    let src_path = src_file.to_string_lossy().to_string();

    let mut lf = input.to_lazy();
    if let Some(ref cols) = step.select_columns {
        let exprs: Vec<Expr> = cols.iter().map(|c| col(c.as_str())).collect();
        lf = lf.select(&exprs);
    }
    if let Some(ref types) = step.output_types {
        for (col_name, type_str) in types {
            if let Some(dtype) = elephant_interface::types::str_to_dtype(type_str) {
                lf = lf.with_column(col(col_name.as_str()).cast(dtype).alias(col_name.as_str()));
            }
        }
    }
    let mut df = lf.collect()?;
    let mut file = File::create(&src_path)?;
    CsvWriter::new(&mut file)
        .include_header(target.has_header)
        .finish(&mut df)?;

    // 2. 用户确认
    if target.confirm {
        eprintln!("\n╔══════════════════════════════════════╗");
        eprintln!("║ 即将执行 bash 脚本:                  ║");
        eprintln!("║   脚本: {command}");
        eprintln!("║   输入文件: {src_path}");
        eprintln!("║   输出文件: {resolved_path}");
        if let Some(ref args) = target.args {
            eprintln!("║   参数: {:?}", args);
        }
        eprintln!("╚══════════════════════════════════════╝");
        eprint!("  确认执行? [y/N]: ");
        std::io::stdout().flush().ok();
        let mut answer = String::new();
        std::io::stdin().read_line(&mut answer).ok();
        if !answer.trim().eq_ignore_ascii_case("y") {
            eprintln!("  已取消");
            let _ = std::fs::remove_file(&src_path);
            return Ok(());
        }
    }

    // 3. 构建并执行命令
    let pb = ProgressBar::new_spinner();
    let spinner_style = ProgressStyle::default_spinner()
        .template("{spinner:.green} {msg}")
        .unwrap();
    pb.set_style(spinner_style);
    pb.set_message(format!("执行: bash {command} ..."));

    let mut cmd = Command::new("bash");
    cmd.arg(command)
       .arg(&src_path)
       .arg(resolved_path);
    if let Some(ref args) = target.args {
        for a in args {
            cmd.arg(a);
        }
    }

    let output = cmd.output().map_err(|e| PipelineError::Operation(
        format!("bash 执行失败: {e}")
    ))?;

    let stdout_str = String::from_utf8_lossy(&output.stdout);
    let stderr_str = String::from_utf8_lossy(&output.stderr);

    // 输出到日志
    if !stdout_str.trim().is_empty() {
        ctx.logger.info(&format!("[bash stdout] {}", stdout_str.trim()));
    }
    if !stderr_str.trim().is_empty() {
        ctx.logger.warn(&format!("[bash stderr] {}", stderr_str.trim()));
    }

    if output.status.success() {
        ctx.logger.info(&format!("bash 完成 (exit=0): {resolved_path}"));
        pb.finish_with_message(format!("bash 完成: {resolved_path}"));
    } else {
        ctx.logger.warn(&format!("bash 失败 (exit={})", output.status));
        pb.finish_with_message(format!("bash 失败 (exit={})", output.status));
        let _ = std::fs::remove_file(&src_path);
        return Err(PipelineError::Operation(format!(
            "脚本返回非零 (exit={}): {stderr_str}",
            output.status
        )));
    }

    // 4. 清理临时文件
    let _ = std::fs::remove_file(&src_path);
    Ok(())
}