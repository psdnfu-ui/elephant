//! `elephant env` — 工作区运行时配置（env.toml）。

use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::process;

use elephant_storage::WorkspaceEnv;

use crate::cli::EnvCommands;

pub fn run(cmd: EnvCommands) {
    match cmd {
        EnvCommands::Init { workspace, force } => handle_init(workspace, force),
        EnvCommands::Get { key, workspace } => handle_get(key, workspace),
        EnvCommands::Set { key, value, workspace } => handle_set(key, value, workspace),
        EnvCommands::Info { workspace } => handle_info(workspace),
    }
}

fn handle_init(workspace: PathBuf, force: bool) {
    if WorkspaceEnv::exists(&workspace) && !force {
        println!(
            "env.toml 已存在: {}（使用 --force 覆盖）",
            WorkspaceEnv::config_path(&workspace).display()
        );
        return;
    }
    match WorkspaceEnv::init(&workspace, force) {
        Ok(_) => {
            println!(
                "已初始化工作区配置: {}",
                WorkspaceEnv::config_path(&workspace).display()
            );
        }
        Err(e) => {
            eprintln!("✗ {e}");
            process::exit(1);
        }
    }
}

fn handle_get(key: Option<String>, workspace: PathBuf) {
    let env = match load_env(&workspace) {
        Ok(e) => e,
        Err(code) => process::exit(code),
    };

    match key {
        Some(k) => match env.get(&k) {
            Ok(Some(v)) => println!("{v}"),
            Ok(None) => {}
            Err(e) => {
                eprintln!("✗ {e}");
                process::exit(2);
            }
        },
        None => {
            for (k, v) in env.list_pairs() {
                println!("{k} = {v}");
            }
        }
    }
}

fn handle_set(key: String, value: String, workspace: PathBuf) {
    let mut env = match load_env(&workspace) {
        Ok(e) => e,
        Err(code) => process::exit(code),
    };
    match env.set(&key, &value) {
        Ok(()) => println!("{key} = {value}"),
        Err(e) => {
            eprintln!("✗ {e}");
            process::exit(2);
        }
    }
}

fn handle_info(workspace: PathBuf) {
    let env = match load_env(&workspace) {
        Ok(e) => e,
        Err(code) => process::exit(code),
    };

    let path = WorkspaceEnv::config_path(&workspace);
    let mut out = io::stdout();
    let _ = writeln!(out, "env.toml: {}", path.display());
    let _ = writeln!(
        out,
        "{:<22} {:<12} {:<18} DESCRIPTION",
        "KEY", "CURRENT", "DEFAULT"
    );
    let _ = writeln!(out, "{}", "-".repeat(72));
    for info in WorkspaceEnv::key_infos() {
        let current = env
            .get(info.canonical)
            .unwrap_or_else(|e| {
                eprintln!("✗ {e}");
                process::exit(2);
            })
            .unwrap_or_else(|| "-".into());
        let _ = writeln!(
            out,
            "{:<22} {:<12} {:<18} {}",
            info.canonical, current, info.default_display, info.description
        );
    }
}

fn load_env(workspace: &Path) -> Result<WorkspaceEnv, i32> {
    WorkspaceEnv::ensure(workspace).map_err(|e| {
        eprintln!("✗ {e}");
        1
    })
}
