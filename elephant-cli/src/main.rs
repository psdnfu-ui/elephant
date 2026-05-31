//! elephant — Spark-SQL CLI entry.

mod cli;
mod env_cmd;
mod remote_cmd;
mod run_cmd;
mod sql_cmd;
mod tui;

use clap::{CommandFactory, Parser};

use cli::{Cli, Commands, RemoteCommands};

fn main() {
    std::panic::set_hook(Box::new(|info| {
        let msg = if let Some(s) = info.payload().downcast_ref::<&str>() {
            s.to_string()
        } else if let Some(s) = info.payload().downcast_ref::<String>() {
            s.clone()
        } else {
            "未知错误".into()
        };
        eprintln!("✗ 程序异常退出: {msg}");
        if let Some(loc) = info.location() {
            eprintln!("   位置: {}:{}", loc.file(), loc.line());
        }
    }));

    let cli = Cli::parse();

    match cli.command {
        None => {
            let _ = Cli::command().print_help();
            eprintln!();
            std::process::exit(2);
        }
        Some(Commands::Run(args)) => run_cmd::run(args),
        Some(Commands::Sql(args)) => sql_cmd::run(args),
        Some(Commands::Env(sub)) => env_cmd::run(sub),
        Some(Commands::Remote(sub)) => match sub {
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
            } => remote_cmd::handle_add(remote_cmd::RemoteAddParams {
                name: &name,
                remote_type: &remote_type,
                host: host.as_deref(),
                port,
                username: user.as_deref(),
                password: password.as_deref(),
                root_path: path.as_deref(),
                description: desc.as_deref(),
                connect_timeout: Some(connect_timeout),
                read_timeout: Some(read_timeout),
                max_retries: Some(max_retries),
                retry_delay: Some(retry_delay),
                fault_tolerant,
            }),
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
