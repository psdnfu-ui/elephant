//! elephant — YAML-driven CSV data processing pipeline.

mod cli;
mod remote_cmd;
mod template;

use std::io::Write;

use clap::Parser;
use elephant_config::CliRunArgs;
use elephant_executor::{DefaultPipelineRunner, PipelineRunner};

use cli::{Cli, Commands, RemoteCommands};
use template::{get_template, TEMPLATE_LIST};

const YAML_REFERENCE: &str = include_str!("../../YAML_REFERENCE.md");

fn main() {
    std::panic::set_hook(Box::new(|info| {
        let msg = if let Some(s) = info.payload().downcast_ref::<&str>() {
            s.to_string()
        } else if let Some(s) = info.payload().downcast_ref::<String>() {
            s.clone()
        } else {
            "未知错误".into()
        };
        eprintln!("✗ 程序异常退出: {}", msg);
        if let Some(loc) = info.location() {
            eprintln!("   位置: {}:{}", loc.file(), loc.line());
        }
    }));

    let cli = Cli::parse();
    let runner = DefaultPipelineRunner;

    match cli.command {
        Commands::Run {
            yaml_file,
            dry_run,
            yes,
            log_level,
            log_file,
            resume,
            no_progress,
            read_threads,
            write_threads,
        } => {
            let cli_args = CliRunArgs {
                dry_run,
                assume_yes: yes,
                log_level,
                log_file,
                resume,
                no_progress,
                shard_concurrency: None,
                read_threads,
                write_threads,
                workspace: None,
            };
            match runner.run_pipeline(&yaml_file, &cli_args) {
                Ok(()) => {
                    eprintln!("✓ 成功完成");
                }
                Err(e) => {
                    eprintln!("✗ 执行失败: {e}");
                    if let Some(src) = std::error::Error::source(&e) {
                        eprintln!("  原因: {src}");
                    }
                    std::process::exit(1);
                }
            }
        }
            Commands::Create {
            output,
            template,
            list,
        } => {
            if list {
                println!("{TEMPLATE_LIST}");
                return;
            }

            let content = match get_template(&template) {
                Some(c) => c,
                None => {
                    eprintln!("✗ 未知模板: '{}'", template);
                    eprintln!("  提示: 使用 --list 查看所有可用模板");
                    std::process::exit(1);
                }
            };

            match std::fs::File::create(&output) {
                Ok(mut f) => {
                    if let Err(e) = f.write_all(content.as_bytes()) {
                        eprintln!("✗ 写入失败: {e}");
                        std::process::exit(1);
                    }
                    eprintln!("✓ 配置已创建 (模板: {template}): {}", output.display());
                    eprintln!("  编辑文件后运行: elephant run {}", output.display());
                }
                Err(e) => {
                    eprintln!("✗ 创建文件失败: {e}");
                    std::process::exit(1);
                }
            }
        }
        Commands::Help => {
            println!("{YAML_REFERENCE}");
        }
        Commands::Remote(sub) => match sub {
            RemoteCommands::Add {
                name,
                remote_type,
                host,
                port,
                user,
                password,
                path,
                desc,
                connect_timeout,
                read_timeout,
                max_retries,
                retry_delay,
                fault_tolerant,
            } => remote_cmd::handle_add(
                &name,
                &remote_type,
                host.as_deref(),
                port,
                user.as_deref(),
                password.as_deref(),
                path.as_deref(),
                desc.as_deref(),
                connect_timeout,
                read_timeout,
                max_retries,
                retry_delay,
                fault_tolerant,
            ),
            RemoteCommands::List => remote_cmd::handle_list(),
            RemoteCommands::Show { name } => remote_cmd::handle_show(&name),
            RemoteCommands::Remove { name } => remote_cmd::handle_remove(&name),
            RemoteCommands::Ping { name } => remote_cmd::handle_ping(&name),
            RemoteCommands::Export { output, names } => {
                remote_cmd::handle_export(output.as_deref(), names.as_deref())
            }
            RemoteCommands::Import { file, force } => remote_cmd::handle_import(&file, force),
        },
    }
}
