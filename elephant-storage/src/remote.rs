//! 远程连接配置管理（SFTP / FTP / MySQL）。
//!
//! 持久化存储于 `~/.elephant/remotes.toml`，密码经 AES-256-GCM 加密。

use crate::crypto;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::io::{self, Write};
use std::path::PathBuf;

// ── 默认值 ──

fn default_connect_timeout() -> u64 { 30 }
fn default_read_timeout() -> u64 { 60 }
fn default_max_retries() -> u32 { 3 }
fn default_retry_delay() -> u64 { 2 }

// ── 结构体 ──

/// 单个远程连接配置。
#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct RemoteConfig {
    /// 连接类型："sftp" / "ftp" / "mysql"
    #[serde(rename = "type")]
    pub remote_type: String,
    /// 主机地址
    pub host: String,
    /// 端口
    pub port: u16,
    /// 用户名
    pub username: String,

    /// 明文密码（旧格式，加载后自动迁移到 password_encrypted）
    #[serde(default, skip_serializing)]
    pub password: Option<String>,

    /// AES-256-GCM 加密后的密码（"base64_nonce:base64_ciphertext"）
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub password_encrypted: Option<String>,

    /// 默认远程路径 / MySQL 数据库名
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub root_path: Option<String>,
    /// 描述信息
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,

    /// SFTP 私钥路径（可选，用于 key-based 认证）
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub private_key_path: Option<String>,

    // ── 连接策略（v0.6.0+）──
    /// 连接超时（秒），默认 30
    #[serde(default = "default_connect_timeout")]
    pub connect_timeout_secs: u64,
    /// 读写超时（秒），默认 60
    #[serde(default = "default_read_timeout")]
    pub read_timeout_secs: u64,
    /// 最大重试次数，默认 3
    #[serde(default = "default_max_retries")]
    pub max_retries: u32,
    /// 重试间隔（秒），默认 2
    #[serde(default = "default_retry_delay")]
    pub retry_delay_secs: u64,
    /// 容错模式：连接失败时返回空结果而非中止
    #[serde(default)]
    pub fault_tolerant: bool,
}

impl RemoteConfig {
    /// 获取解密后的密码（优先 encrypted → fallback password → 空字符串）。
    pub fn get_password(&self) -> String {
        if let Some(ref enc) = self.password_encrypted {
            crypto::decrypt_password(enc).unwrap_or_else(|e| {
                eprintln!("    ⚠ 密码解密失败: {e}");
                String::new()
            })
        } else {
            self.password.as_deref().unwrap_or("").to_string()
        }
    }

    /// 密码展示用（始终返回 "****" 而非明文）。
    pub fn password_display(&self) -> &str {
        if self.password_encrypted.is_some() || self.password.is_some() {
            "****"
        } else {
            "(未设置)"
        }
    }

    /// 是否有密码设置。
    pub fn has_password(&self) -> bool {
        self.password_encrypted.is_some() || self.password.is_some()
    }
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

    /// 从磁盘加载配置，自动迁移旧格式密码。
    pub fn load() -> Result<Self, String> {
        Self::ensure_dir()?;
        let path = Self::config_path();
        if !path.exists() {
            return Ok(Self::default());
        }
        let content =
            std::fs::read_to_string(&path).map_err(|e| format!("读取配置失败: {e}"))?;
        if content.trim().is_empty() {
            return Ok(Self::default());
        }
        let mut store: Self =
            toml::from_str(&content).map_err(|e| format!("解析 TOML 失败: {e}"))?;

        // 迁移旧明文密码 → 加密存储
        let mut migrated = false;
        for cfg in store.remotes.values_mut() {
            if cfg.password_encrypted.is_none() {
                if let Some(ref plain) = cfg.password {
                    match crypto::encrypt_password(plain) {
                        Ok(enc) => {
                            cfg.password_encrypted = Some(enc);
                            cfg.password = None;
                            migrated = true;
                        }
                        Err(e) => {
                            eprintln!("    ⚠ 密码加密迁移失败 ({}@{}): {e}", cfg.host, cfg.username,);
                        }
                    }
                }
            }
        }
        if migrated {
            store.save().ok();
            eprintln!("    🔒 已自动迁移明文密码到加密存储");
        }

        Ok(store)
    }

    /// 保存配置到磁盘。
    pub fn save(&self) -> Result<(), String> {
        Self::ensure_dir()?;
        let path = Self::config_path();
        let toml_str =
            toml::to_string_pretty(self).map_err(|e| format!("序列化 TOML 失败: {e}"))?;
        let mut file =
            std::fs::File::create(&path).map_err(|e| format!("创建文件失败: {e}"))?;
        file.write_all(toml_str.as_bytes())
            .map_err(|e| format!("写入文件失败: {e}"))
    }

    /// 添加或覆盖远程连接。
    pub fn add(
        &mut self,
        name: &str,
        remote_type: &str,
        host: &str,
        port: u16,
        username: &str,
        password_plain: Option<&str>,
        root_path: Option<&str>,
        description: Option<&str>,
        connect_timeout_secs: u64,
        read_timeout_secs: u64,
        max_retries: u32,
        retry_delay_secs: u64,
        fault_tolerant: bool,
    ) {
        let password_encrypted = password_plain
            .filter(|p| !p.is_empty())
            .map(|p| crypto::encrypt_password(p).unwrap_or_else(|e| {
                eprintln!("    ⚠ 密码加密失败: {e}");
                String::new()
            }))
            .filter(|s| !s.is_empty());

        self.remotes.insert(
            name.to_string(),
            RemoteConfig {
                remote_type: remote_type.to_string(),
                host: host.to_string(),
                port,
                username: username.to_string(),
                password: None,
                password_encrypted,
                private_key_path: None,
                root_path: root_path.map(|s| s.to_string()),
                description: description.map(|s| s.to_string()),
                connect_timeout_secs,
                read_timeout_secs,
                max_retries,
                retry_delay_secs,
                fault_tolerant,
            },
        );
    }

    /// 删除远程连接。
    pub fn remove(&mut self, name: &str) -> Result<(), String> {
        self.remotes
            .remove(name)
            .map(|_| ())
            .ok_or_else(|| format!("remote '{name}' 不存在"))
    }

    /// 查找远程连接。
    pub fn get(&self, name: &str) -> Option<&RemoteConfig> {
        self.remotes.get(name)
    }

    /// 导出为 TOML 字符串。
    pub fn export_toml(&self) -> Result<String, String> {
        let header = format!(
            "# elephant remote export — {}\n# 密码已加密（AES-256-GCM），可安全传输\n\n",
            chrono_now()
        );
        let body =
            toml::to_string_pretty(self).map_err(|e| format!("序列化 TOML 失败: {e}"))?;
        Ok(header + &body)
    }

    /// 从 TOML 字符串导入（合并模式，同名覆盖确认在外层处理）。
    pub fn import_toml(toml_str: &str) -> Result<Self, String> {
        // 跳过注释头
        let body: String = toml_str
            .lines()
            .filter(|l| !l.trim_start().starts_with('#'))
            .collect::<Vec<_>>()
            .join("\n");
        toml::from_str(&body).map_err(|e| format!("导入解析失败: {e}"))
    }

    /// 合并另一个 store 到当前 store。
    /// 返回被覆盖的名称列表。
    pub fn merge(&mut self, other: RemoteStore) -> Vec<String> {
        let mut overwritten = Vec::new();
        for (name, cfg) in other.remotes {
            if self.remotes.contains_key(&name) {
                overwritten.push(name.clone());
            }
            self.remotes.insert(name, cfg);
        }
        overwritten
    }
}

/// 跨平台获取用户 home 目录。
fn dirs_fallback() -> PathBuf {
    std::env::var("HOME")
        .or_else(|_| std::env::var("USERPROFILE"))
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from("."))
}

/// 当前时间字符串（用于导出元数据）。
fn chrono_now() -> String {
    // 不使用 chrono crate，自行构造 ISO 8601
    use std::time::SystemTime;
    match SystemTime::now().duration_since(SystemTime::UNIX_EPOCH) {
        Ok(d) => {
            let secs = d.as_secs();
            // 简单格式化（UTC）
            let day = secs / 86400;
            // 粗略计算年月日
            let (y, m, d) = civil_from_days(day as i64 + 719468);
            let time_secs = secs % 86400;
            let h = time_secs / 3600;
            let min = (time_secs % 3600) / 60;
            let s = time_secs % 60;
            format!("{y:04}-{m:02}-{d:02}T{h:02}:{min:02}:{s:02}Z")
        }
        Err(_) => String::from("unknown"),
    }
}

/// 从 Rata Die 天数反推公历日期（简化版，1970-2100 区间）。
fn civil_from_days(rd: i64) -> (i64, u32, u32) {
    // 基于算法：https://howardhinnant.github.io/date_algorithms.html
    let z = rd;
    let era = if z >= 0 { z } else { z - 146096 };
    let doe = (era - ((era as i128 * 1461 / 4 - ((era as i128 * 1461 / 4) >> 38)) as i64)).unsigned_abs() as u64;
    let yoe = (doe * 2939745 / 29399904) as i64;
    let y = yoe + (era / 146097) * 400;
    let doy = doe as i64 - (yoe * 365 + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { (mp + 3) as u32 } else { (mp - 9) as u32 };
    let y = if m <= 2 { y + 1 } else { y };
    (y, m, d)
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
    connect_timeout: Option<u64>,
    read_timeout: Option<u64>,
    max_retries: Option<u32>,
    retry_delay: Option<u64>,
    fault_tolerant: bool,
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

    // 覆盖确认：显示旧信息，密码不展示明文
    if let Some(old) = existing {
        eprintln!("\n  remote '{name}' 已存在，当前配置：");
        let pw = old.password_display();
        let desc = old.description.as_deref().unwrap_or("—");
        let path = old.root_path.as_deref().unwrap_or("—");
        eprintln!("    类型:   {}", old.remote_type);
        eprintln!("    主机:   {}", old.host);
        eprintln!("    端口:   {}", old.port);
        eprintln!("    用户:   {}", old.username);
        eprintln!("    密码:   {pw}");
        eprintln!("    路径:   {path}");
        eprintln!("    描述:   {desc}");
        if old.connect_timeout_secs != default_connect_timeout()
            || old.read_timeout_secs != default_read_timeout()
            || old.max_retries != default_max_retries()
            || old.retry_delay_secs != default_retry_delay()
            || old.fault_tolerant
        {
            eprintln!(
                "    策略:   超时={}s/{}s 重试={}×{}s 容错={}",
                old.connect_timeout_secs,
                old.read_timeout_secs,
                old.max_retries,
                old.retry_delay_secs,
                old.fault_tolerant
            );
        }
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

    // 交互式输入
    let interactive = host.is_none();
    let old_host = existing.map(|c| c.host.as_str());
    let old_port_str = existing.map(|c| c.port.to_string());
    let old_user = existing.map(|c| c.username.as_str());

    let host = resolve(host, "主机", old_host);
    let port: u16 = port.unwrap_or_else(|| {
        let default_port = old_port_str
            .as_deref()
            .unwrap_or(if remote_type == "sftp" { "22" } else if remote_type == "ftp" { "21" } else { "3306" });
        ask("端口", Some(default_port))
            .unwrap_or_else(|| default_port.to_string())
            .parse()
            .unwrap_or(if remote_type == "sftp" { 22 } else if remote_type == "ftp" { 21 } else { 3306 })
    });
    let username = resolve(username, "用户名", old_user);

    // 密码：使用 rpassword 不回显
    let password_plain = if interactive {
        let old_has_pw = existing.map(|c| c.has_password()).unwrap_or(false);
        let default_hint = if old_has_pw { "(已设置，回车保留)" } else { "(可选)" };
        read_password_secure("密码", default_hint, old_has_pw)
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

    // 连接策略
    let old_ct = existing.map(|c| c.connect_timeout_secs);
    let old_rt = existing.map(|c| c.read_timeout_secs);
    let old_mr = existing.map(|c| c.max_retries);
    let old_rd = existing.map(|c| c.retry_delay_secs);
    let old_ft = existing.map(|c| c.fault_tolerant);

    let connect_timeout = connect_timeout.unwrap_or_else(|| {
        if interactive {
            ask_u64("连接超时(秒)", old_ct.unwrap_or(default_connect_timeout()))
        } else {
            old_ct.unwrap_or(default_connect_timeout())
        }
    });
    let read_timeout = read_timeout.unwrap_or_else(|| {
        if interactive {
            ask_u64("读写超时(秒)", old_rt.unwrap_or(default_read_timeout()))
        } else {
            old_rt.unwrap_or(default_read_timeout())
        }
    });
    let max_retries = max_retries.unwrap_or_else(|| {
        if interactive {
            ask_u32("最大重试次数", old_mr.unwrap_or(default_max_retries()))
        } else {
            old_mr.unwrap_or(default_max_retries())
        }
    });
    let retry_delay = retry_delay.unwrap_or_else(|| {
        if interactive {
            ask_u64("重试间隔(秒)", old_rd.unwrap_or(default_retry_delay()))
        } else {
            old_rd.unwrap_or(default_retry_delay())
        }
    });
    let fault_tolerant = if interactive && !fault_tolerant {
        let default_yn = if old_ft.unwrap_or(false) { "y" } else { "n" };
        ask("容错模式(y/n)", Some(default_yn))
            .map(|a| a.eq_ignore_ascii_case("y"))
            .unwrap_or(false)
    } else {
        fault_tolerant || old_ft.unwrap_or(false)
    };

    store.add(
        name,
        remote_type,
        &host,
        port,
        &username,
        password_plain.as_deref(),
        root_path.as_deref(),
        description.as_deref(),
        connect_timeout,
        read_timeout,
        max_retries,
        retry_delay,
        fault_tolerant,
    );

    if let Err(e) = store.save() {
        eprintln!("✗ {e}");
        std::process::exit(1);
    }

    let pw_display = if password_plain.is_some() { "****" } else { "(未设置)" };
    let path_display = root_path.as_deref().unwrap_or("—");
    let desc = description.as_deref().unwrap_or("—");
    let strategy = format!(
        "超时={}s/{}s 重试={}×{}s 容错={}",
        connect_timeout, read_timeout, max_retries, retry_delay, fault_tolerant
    );
    if existed {
        eprintln!(
            "✓ 已更新 remote '{name}' ({desc}) → {remote_type}://{username}@{host}:{port}{path_display}  密码={pw_display}  {strategy}"
        );
    } else {
        eprintln!(
            "✓ 已添加 remote '{name}' ({desc}) → {remote_type}://{username}@{host}:{port}  密码={pw_display}  {strategy}"
        );
    }
}

/// 使用 rpassword 安全读取密码（不回显）。
fn read_password_secure(label: &str, hint: &str, has_existing: bool) -> Option<String> {
    eprint!("  {label} {hint}: ");
    io::stdout().flush().ok();
    match rpassword::read_password() {
        Ok(pw) => {
            let pw = pw.trim().to_string();
            if pw.is_empty() {
                if has_existing {
                    None // 保留旧密码
                } else {
                    None
                }
            } else if pw == "-" {
                Some(String::new()) // 显式清空
            } else {
                Some(pw)
            }
        }
        Err(e) => {
            eprintln!("\n    ⚠ 读取密码失败: {e}");
            None
        }
    }
}

/// 解析值：已有值直接返回，否则提示输入。
fn resolve(value: Option<&str>, label: &str, default: Option<&str>) -> String {
    if let Some(v) = value {
        return v.to_string();
    }
    ask(label, default).unwrap_or_default()
}

/// 解析可选值。
fn resolve_opt(value: Option<&str>, label: &str, default: Option<&str>) -> Option<String> {
    if let Some(v) = value {
        if v == "-" {
            return None;
        }
        return Some(v.to_string());
    }
    ask(label, default).filter(|s| !s.is_empty())
}

/// 交互式提问。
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

/// 交互式提问 u64。
fn ask_u64(label: &str, default: u64) -> u64 {
    let def_str = default.to_string();
    ask(label, Some(&def_str))
        .unwrap_or(def_str)
        .parse()
        .unwrap_or(default)
}

/// 交互式提问 u32。
fn ask_u32(label: &str, default: u32) -> u32 {
    let def_str = default.to_string();
    ask(label, Some(&def_str))
        .unwrap_or(def_str)
        .parse()
        .unwrap_or(default)
}

// ── list / show / remove ──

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
        "{:<16} {:<6} {:<22} {:<6} {:<12} {:<6} {:<8} {}",
        "名称", "类型", "主机", "端口", "用户", "密码", "路径", "描述"
    );
    println!("{}", "─".repeat(96));
    for (name, cfg) in &store.remotes {
        let path = cfg.root_path.as_deref().unwrap_or("—");
        let desc = cfg.description.as_deref().unwrap_or("—");
        let pw = cfg.password_display();
        println!(
            "{:<16} {:<6} {:<22} {:<6} {:<12} {:<6} {:<8} {}",
            name, cfg.remote_type, cfg.host, cfg.port, cfg.username, pw, path, desc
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
            let pw = cfg.password_display();
            let path_display = cfg.root_path.as_deref().unwrap_or("—");
            let desc = cfg.description.as_deref().unwrap_or("—");
            let enc_status = if cfg.password_encrypted.is_some() {
                "AES-256-GCM"
            } else if cfg.password.is_some() {
                "明文（待迁移）"
            } else {
                "—"
            };
            println!("  名称:       {name}");
            println!("  描述:       {desc}");
            println!("  类型:       {}", cfg.remote_type);
            println!("  主机:       {}", cfg.host);
            println!("  端口:       {}", cfg.port);
            println!("  用户名:     {}", cfg.username);
            println!("  密码:       {pw}");
            println!("  加密状态:   {enc_status}");
            println!("  路径:       {path_display}");
            println!("  连接超时:   {}s", cfg.connect_timeout_secs);
            println!("  读写超时:   {}s", cfg.read_timeout_secs);
            println!("  最大重试:   {}次", cfg.max_retries);
            println!("  重试间隔:   {}s", cfg.retry_delay_secs);
            println!("  容错模式:   {}", if cfg.fault_tolerant { "开启" } else { "关闭" });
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

// ── ping ──

pub fn handle_ping(name: &str) {
    let store = match RemoteStore::load() {
        Ok(s) => s,
        Err(e) => {
            eprintln!("✗ {e}");
            std::process::exit(1);
        }
    };

    let cfg = match store.get(name) {
        Some(c) => c,
        None => {
            eprintln!("✗ remote '{name}' 不存在");
            std::process::exit(1);
        }
    };

    // 超时使用 connect_timeout_secs（秒→毫秒）
    let timeout_ms = cfg.connect_timeout_secs * 1000;

    match cfg.remote_type.as_str() {
        "mysql" => ping_mysql(cfg, timeout_ms),
        "sftp" | "ftp" => ping_curl(cfg, timeout_ms),
        other => {
            eprintln!("✗ 不支持的类型: {other}");
            std::process::exit(1);
        }
    }
}

fn ping_mysql(cfg: &RemoteConfig, timeout_ms: u64) {
    use mysql::prelude::Queryable;
    use std::time::Instant;
    let start = Instant::now();

    let db = cfg.root_path.as_deref().unwrap_or("");
    let pass = cfg.get_password();
    let opts = mysql::OptsBuilder::new()
        .ip_or_hostname(Some(&cfg.host))
        .tcp_port(cfg.port)
        .user(Some(&cfg.username))
        .pass(Some(&pass))
        .db_name(Some(db))
        .tcp_connect_timeout(Some(std::time::Duration::from_millis(timeout_ms)));

    match mysql::Conn::new(opts) {
        Ok(mut conn) => {
            let elapsed = start.elapsed();
            // 获取服务器版本
            let version: String = conn
                .query_first("SELECT VERSION()")
                .ok()
                .flatten()
                .unwrap_or_else(|| "unknown".to_string());
            eprintln!(
                "✓ MySQL 连接成功  {}ms  服务器版本: {version}",
                elapsed.as_millis()
            );
        }
        Err(e) => {
            let elapsed = start.elapsed();
            eprintln!("✗ MySQL 连接失败 ({}ms): {e}", elapsed.as_millis());
            std::process::exit(1);
        }
    }
}

fn ping_curl(cfg: &RemoteConfig, timeout_ms: u64) {
    use std::time::Instant;
    let start = Instant::now();

    let user = &cfg.username;
    let pass = cfg.get_password();
    let proto = cfg.remote_type.as_str();
    let url = format!("{}://{}:{}/", proto, cfg.host, cfg.port);

    let mut easy = curl::easy::Easy::new();
    easy.url(&url).unwrap();
    easy.username(user).unwrap();
    if let Some(ref key_path) = cfg.private_key_path {
        easy.ssl_key(key_path).ok();
    } else {
        easy.password(&pass).unwrap();
    }
    easy.ssl_verify_host(false).ok();
    easy.ssl_verify_peer(false).ok();
    easy.connect_timeout(std::time::Duration::from_millis(timeout_ms)).ok();
    easy.nobody(true).ok(); // HEAD 请求，不下载数据
    // FTP 需要自定义请求来避免数据连接
    if proto == "ftp" {
        easy.custom_request("NOOP").ok();
    }

    match easy.perform() {
        Ok(()) => {
            let elapsed = start.elapsed();
            let code = easy.response_code().unwrap_or(0);
            eprintln!(
                "✓ {proto} 连接成功  {}ms  响应码: {code}",
                elapsed.as_millis()
            );
        }
        Err(e) => {
            let elapsed = start.elapsed();
            eprintln!("✗ {proto} 连接失败 ({}ms): {e}", elapsed.as_millis());
            std::process::exit(1);
        }
    }
}

// ── export / import ──

pub fn handle_export(output: Option<&str>, names: Option<&[String]>) {
    let store = match RemoteStore::load() {
        Ok(s) => s,
        Err(e) => {
            eprintln!("✗ {e}");
            std::process::exit(1);
        }
    };

    // 过滤指定名称
    let export_store = if let Some(ns) = names {
        let mut filtered = RemoteStore::default();
        for n in ns {
            if let Some(cfg) = store.get(n) {
                filtered.remotes.insert(n.clone(), cfg.clone());
            } else {
                eprintln!("⚠ remote '{n}' 不存在，已跳过");
            }
        }
        if filtered.remotes.is_empty() {
            eprintln!("✗ 没有可导出的连接");
            std::process::exit(1);
        }
        filtered
    } else {
        store
    };

    let toml_str = match export_store.export_toml() {
        Ok(s) => s,
        Err(e) => {
            eprintln!("✗ {e}");
            std::process::exit(1);
        }
    };

    match output {
        Some(path) => {
            std::fs::write(path, &toml_str).unwrap_or_else(|e| {
                eprintln!("✗ 写入文件失败: {e}");
                std::process::exit(1);
            });
            eprintln!("✓ 已导出 {} 个连接 → {path}", export_store.remotes.len());
        }
        None => {
            println!("{toml_str}");
        }
    }
}

pub fn handle_import(file: &str, force: bool) {
    let content = match std::fs::read_to_string(file) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("✗ 读取文件失败: {e}");
            std::process::exit(1);
        }
    };

    let import_store = match RemoteStore::import_toml(&content) {
        Ok(s) => s,
        Err(e) => {
            eprintln!("✗ {e}");
            std::process::exit(1);
        }
    };

    if import_store.remotes.is_empty() {
        eprintln!("⚠ 导入文件没有包含任何连接");
        return;
    }

    let mut current = match RemoteStore::load() {
        Ok(s) => s,
        Err(e) => {
            eprintln!("✗ {e}");
            std::process::exit(1);
        }
    };

    // 检查冲突
    let conflicts: Vec<String> = import_store
        .remotes
        .keys()
        .filter(|k| current.remotes.contains_key(*k))
        .cloned()
        .collect();

    if !conflicts.is_empty() && !force {
        eprintln!("\n  以下连接将被覆盖:");
        for c in &conflicts {
            eprintln!("    - {c}");
        }
        eprint!("\n  确认导入并覆盖? [y/N]: ");
        io::stdout().flush().ok();
        let mut answer = String::new();
        if io::stdin().read_line(&mut answer).is_err()
            || !answer.trim().eq_ignore_ascii_case("y")
        {
            eprintln!("  已取消");
            return;
        }
    }

    let overwritten = current.merge(import_store);
    let count = overwritten.len();
    let total = current.remotes.len();

    if let Err(e) = current.save() {
        eprintln!("✗ {e}");
        std::process::exit(1);
    }

    if count > 0 {
        eprintln!(
            "✓ 已导入 {total} 个连接（{} 个被覆盖）",
            count
        );
    } else {
        eprintln!("✓ 已导入 {total} 个连接");
    }
}
