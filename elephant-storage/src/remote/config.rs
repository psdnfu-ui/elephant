//! 远程连接配置管理（SFTP / FTP）。
//!
//! 持久化存储于 `~/.elephant/remotes.toml`，密码经 AES-256-GCM 加密。

use crate::crypto;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::io::Write;
use std::path::PathBuf;

// ── 默认值 ──

pub fn default_connect_timeout() -> u64 { 30 }
pub fn default_read_timeout() -> u64 { 60 }
pub fn default_max_retries() -> u32 { 3 }
pub fn default_retry_delay() -> u64 { 2 }

// ── 结构体 ──

/// 单个远程连接配置。
#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct RemoteConfig {
    /// 连接类型："sftp" / "ftp"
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

    /// 默认远程路径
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
            if cfg.password_encrypted.is_none()
                && let Some(ref plain) = cfg.password {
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
    /// 添加或更新远程连接。
    #[allow(clippy::too_many_arguments)]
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
    let doe = (era - ((era as i128 * 1461 / 4 - ((era as i128 * 1461 / 4) >> 38)) as i64)).unsigned_abs();
    let yoe = (doe * 2939745 / 29399904) as i64;
    let y = yoe + (era / 146097) * 400;
    let doy = doe as i64 - (yoe * 365 + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { (mp + 3) as u32 } else { (mp - 9) as u32 };
    let y = if m <= 2 { y + 1 } else { y };
    (y, m, d)
}
