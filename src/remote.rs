//! 远程连接配置管理（SFTP / FTP）。
//!
//! 持久化存储于 `~/.elephant/remotes.toml`，支持 CRUD 操作。

use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::io::{self, Write};
use std::path::PathBuf;

/// 单个远程连接配置。
#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct RemoteConfig {
    /// 连接类型："sftp" 或 "ftp"
    #[serde(rename = "type")]
    pub remote_type: String,
    /// 主机地址
    pub host: String,
    /// 端口
    pub port: u16,
    /// 用户名
    pub username: String,
    /// 密码（可选，未保存时运行时提示）
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub password: Option<String>,
    /// 默认远程路径
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub root_path: Option<String>,
    /// 描述信息
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
}

/// 远程连接存储（name → RemoteConfig）。
#[derive(Debug, Serialize, Deserialize, Default)]
pub struct RemoteStore {
    pub remotes: BTreeMap<String, RemoteConfig>,
}

impl RemoteStore {
    /// 配置文件路径：~/.elephant/remotes.toml
    fn config_path() -> PathBuf {
        let home = dirs_fallback();
        home.join(".elephant").join("remotes.toml")
    }

    /// 确保配置目录存在。
    fn ensure_dir() -> Result<(), String> {
        let dir = dirs_fallback().join(".elephant");
        std::fs::create_dir_all(&dir)
            .map_err(|e| format!("无法创建目录 {}: {}", dir.display(), e))
    }

    /// 从磁盘加载配置。
    pub fn load() -> Result<Self, String> {
        Self::ensure_dir()?;
        let path = Self::config_path();
        if !path.exists() {
            return Ok(Self::default());
        }
        let content =
            std::fs::read_to_string(&path).map_err(|e| format!("读取配置失败: {}", e))?;
        if content.trim().is_empty() {
            return Ok(Self::default());
        }
        toml::from_str(&content).map_err(|e| format!("解析 TOML 失败: {}", e))
    }

    /// 保存配置到磁盘。
    pub fn save(&self) -> Result<(), String> {
        Self::ensure_dir()?;
        let path = Self::config_path();
        let toml_str =
            toml::to_string_pretty(self).map_err(|e| format!("序列化 TOML 失败: {}", e))?;
        let mut file =
            std::fs::File::create(&path).map_err(|e| format!("创建文件失败: {}", e))?;
        file.write_all(toml_str.as_bytes())
            .map_err(|e| format!("写入文件失败: {}", e))
    }

    /// 添加或覆盖远程连接。
    pub fn add(
        &mut self,
        name: &str,
        remote_type: &str,
        host: &str,
        port: u16,
        username: &str,
        password: Option<&str>,
        root_path: Option<&str>,
        description: Option<&str>,
    ) {
        self.remotes.insert(
            name.to_string(),
            RemoteConfig {
                remote_type: remote_type.to_string(),
                host: host.to_string(),
                port,
                username: username.to_string(),
                password: password.map(|s| s.to_string()),
                root_path: root_path.map(|s| s.to_string()),
                description: description.map(|s| s.to_string()),
            },
        );
    }

    /// 删除远程连接。
    pub fn remove(&mut self, name: &str) -> Result<(), String> {
        self.remotes
            .remove(name)
            .map(|_| ())
            .ok_or_else(|| format!("remote '{}' 不存在", name))
    }

    /// 查找远程连接。
    pub fn get(&self, name: &str) -> Option<&RemoteConfig> {
        self.remotes.get(name)
    }
}

/// 跨平台获取用户 home 目录。
fn dirs_fallback() -> PathBuf {
    std::env::var("HOME")
        .or_else(|_| std::env::var("USERPROFILE"))
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from("."))
}

// ── CLI handler ──

pub fn handle_add(
    name: &str,
    remote_type: &str,
    host: Option<&str>,
    port: Option<u16>,
    username: Option<&str>,
    password: Option<&str>,
    root_path: Option<&str>,
    description: Option<&str>,
) {
    let mut store = match RemoteStore::load() {
        Ok(s) => s,
        Err(e) => {
            eprintln!("✗ {e}");
            std::process::exit(1);
        }
    };

    let existed = store.get(name).is_some();
    let existing = store.get(name);

    // 覆盖确认：显示旧信息，询问是否覆盖
    if let Some(old) = existing {
        eprintln!("\n  remote '{name}' 已存在，当前配置：");
        let pw = old.password.as_deref().unwrap_or("(未设置)");
        let desc = old.description.as_deref().unwrap_or("—");
        let path = old.root_path.as_deref().unwrap_or("—");
        eprintln!("    类型:   {}", old.remote_type);
        eprintln!("    主机:   {}", old.host);
        eprintln!("    端口:   {}", old.port);
        eprintln!("    用户:   {}", old.username);
        eprintln!("    密码:   {pw}");
        eprintln!("    路径:   {path}");
        eprintln!("    描述:   {desc}");
        eprint!("\n  确认覆盖? [y/N]: ");
        io::stdout().flush().ok();
        let mut answer = String::new();
        if io::stdin().read_line(&mut answer).is_err()
            || !answer.trim().eq_ignore_ascii_case("y")
        {
            eprintln!("  已取消");
            return;
        }
    }

    // 交互式输入：已有值优先，否则提示输入
    let interactive = host.is_none();
    let old_host = existing.map(|c| c.host.as_str());
    let old_port_str = existing.map(|c| c.port.to_string());
    let old_user = existing.map(|c| c.username.as_str());

    let host = resolve(host, "主机", old_host);
    let port: u16 = port.unwrap_or_else(|| {
        let default_port = old_port_str
            .as_deref()
            .unwrap_or(if remote_type == "sftp" { "22" } else { "21" });
        ask("端口", Some(default_port))
            .unwrap_or_else(|| default_port.to_string())
            .parse()
            .unwrap_or(if remote_type == "sftp" { 22 } else { 21 })
    });
    let username = resolve(username, "用户名", old_user);

    // 交互模式下也提示可选字段（密码、路径、描述）
    let password = if interactive {
        let old_pw = existing.and_then(|c| c.password.as_deref());
        resolve_opt(password, "密码", old_pw)
    } else {
        password.map(|s| s.to_string())
    };
    let root_path = if interactive {
        let old_path = existing.and_then(|c| c.root_path.as_deref());
        resolve_opt(root_path, "远程路径", old_path)
    } else {
        root_path.map(|s| s.to_string())
    };
    let description = if interactive {
        let old_desc = existing.and_then(|c| c.description.as_deref());
        resolve_opt(description, "描述", old_desc)
    } else {
        description.map(|s| s.to_string())
    };

    store.add(name, remote_type, &host, port, &username, password.as_deref(), root_path.as_deref(), description.as_deref());

    if let Err(e) = store.save() {
        eprintln!("✗ {e}");
        std::process::exit(1);
    }

    let pw_display = password.as_deref().map(|_| "***").unwrap_or("(未设置)");
    let path_display = root_path.as_deref().unwrap_or("—");
    let desc = description.as_deref().unwrap_or("—");
    if existed {
        eprintln!("✓ 已更新 remote '{name}' ({desc}) → {remote_type}://{username}@{host}:{port}{path_display}");
    } else {
        eprintln!("✓ 已添加 remote '{name}' ({desc}) → {remote_type}://{username}@{host}:{port}  密码={pw_display})");
    }
}

/// 解析值：已有值直接返回，否则提示输入（显示已有默认值）。
fn resolve(value: Option<&str>, label: &str, default: Option<&str>) -> String {
    if let Some(v) = value {
        return v.to_string();
    }
    ask(label, default).unwrap_or_default()
}

/// 解析可选值：已有值直接返回，否则交互式提示。
fn resolve_opt(value: Option<&str>, label: &str, default: Option<&str>) -> Option<String> {
    if let Some(v) = value {
        if v == "-" {
            return None;
        }
        return Some(v.to_string());
    }
    ask(label, default).filter(|s| !s.is_empty())
}

/// 交互式提问，返回用户输入（带默认值提示）。
fn ask(label: &str, default: Option<&str>) -> Option<String> {
    match default {
        Some(d) if !d.is_empty() => {
            eprint!("  {label} [{d}]: ");
        }
        _ => {
            eprint!("  {label}: ");
        }
    }
    io::stdout().flush().ok();
    let mut buf = String::new();
    io::stdin().read_line(&mut buf).ok()?;
    let trimmed = buf.trim().to_string();
    if trimmed.is_empty() {
        default.map(|s| s.to_string())
    } else {
        Some(trimmed)
    }
}

pub fn handle_list() {
    let store = match RemoteStore::load() {
        Ok(s) => s,
        Err(e) => {
            eprintln!("✗ {e}");
            std::process::exit(1);
        }
    };

    if store.remotes.is_empty() {
        println!("（无远程连接）");
        return;
    }

    println!(
        "{:<16} {:<6} {:<22} {:<6} {:<12} {:<10} {}",
        "名称", "类型", "主机", "端口", "用户", "路径", "描述"
    );
    println!("{}", "─".repeat(90));
    for (name, cfg) in &store.remotes {
        let path = cfg.root_path.as_deref().unwrap_or("—");
        let desc = cfg.description.as_deref().unwrap_or("—");
        println!(
            "{:<16} {:<6} {:<22} {:<6} {:<12} {:<10} {}",
            name, cfg.remote_type, cfg.host, cfg.port, cfg.username, path, desc
        );
    }
}

pub fn handle_show(name: &str) {
    let store = match RemoteStore::load() {
        Ok(s) => s,
        Err(e) => {
            eprintln!("✗ {e}");
            std::process::exit(1);
        }
    };

    match store.get(name) {
        Some(cfg) => {
            let pw_display = cfg.password.as_ref().map(|_| "***").unwrap_or("(未设置)");
            let path_display = cfg.root_path.as_deref().unwrap_or("—");
            let desc = cfg.description.as_deref().unwrap_or("—");
            println!("  名称:     {name}");
            println!("  描述:     {desc}");
            println!("  类型:     {}", cfg.remote_type);
            println!("  主机:     {}", cfg.host);
            println!("  端口:     {}", cfg.port);
            println!("  用户名:   {}", cfg.username);
            println!("  密码:     {pw_display}");
            println!("  路径:     {path_display}");
        }
        None => {
            eprintln!("✗ remote '{name}' 不存在");
            std::process::exit(1);
        }
    }
}

pub fn handle_remove(name: &str) {
    let mut store = match RemoteStore::load() {
        Ok(s) => s,
        Err(e) => {
            eprintln!("✗ {e}");
            std::process::exit(1);
        }
    };

    match store.remove(name) {
        Ok(()) => {
            if let Err(e) = store.save() {
                eprintln!("✗ {e}");
                std::process::exit(1);
            }
            eprintln!("✓ 已删除 remote '{name}'");
        }
        Err(e) => {
            eprintln!("✗ {e}");
            std::process::exit(1);
        }
    }
}
