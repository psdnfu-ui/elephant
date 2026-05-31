//! 远程连接 CLI 命令（交互式 handler）。

use std::io::{self, Write};

use elephant_storage::remote::{
    default_connect_timeout, default_max_retries, default_retry_delay, default_read_timeout,
    RemoteConfig, RemoteStore,
};

/// `remote add` 命令参数。
pub struct RemoteAddParams<'a> {
    pub name: &'a str,
    pub remote_type: &'a str,
    pub host: Option<&'a str>,
    pub port: Option<u16>,
    pub username: Option<&'a str>,
    pub password: Option<&'a str>,
    pub root_path: Option<&'a str>,
    pub description: Option<&'a str>,
    pub connect_timeout: Option<u64>,
    pub read_timeout: Option<u64>,
    pub max_retries: Option<u32>,
    pub retry_delay: Option<u64>,
    pub fault_tolerant: bool,
}

pub fn handle_add(params: RemoteAddParams<'_>) {
    let RemoteAddParams {
        name,
        remote_type,
        host,
        port,
        username,
        password,
        root_path,
        description,
        connect_timeout,
        read_timeout,
        max_retries,
        retry_delay,
        fault_tolerant,
    } = params;
    if !matches!(remote_type, "sftp" | "ftp") {
        eprintln!("✗ 不支持的连接类型: {remote_type}（仅支持 sftp / ftp）");
        std::process::exit(1);
    }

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
            .unwrap_or(if remote_type == "sftp" { "22" } else { "21" });
        ask("端口", Some(default_port))
            .unwrap_or_else(|| default_port.to_string())
            .parse()
            .unwrap_or(if remote_type == "sftp" { 22 } else { 21 })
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
fn read_password_secure(label: &str, hint: &str, _has_existing: bool) -> Option<String> {
    eprint!("  {label} {hint}: ");
    io::stdout().flush().ok();
    match rpassword::read_password() {
        Ok(pw) => {
            let pw = pw.trim().to_string();
            if pw.is_empty() {
                None // 空密码：保留旧密码（如有）或 None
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
        "{:<16} {:<6} {:<22} {:<6} {:<12} {:<6} {:<8} 描述",
        "名称", "类型", "主机", "端口", "用户", "密码", "路径"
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
        "sftp" | "ftp" => ping_curl(cfg, timeout_ms),
        other => {
            eprintln!("✗ 不支持的类型: {other}");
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
