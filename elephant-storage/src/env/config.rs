//! 工作区 env.toml 持久化与 key 注册表。

use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

/// env.toml 字段（工作区本地，非全局）。
#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq)]
pub struct EnvConfig {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub shard_size_mb: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub read_threads: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub write_threads: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub n_threads: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub log_level: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub read_chunk_size: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub window_coefficient: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cache_enabled: Option<bool>,
}

impl EnvConfig {
    pub fn defaults() -> Self {
        Self {
            shard_size_mb: Some(16),
            read_threads: None,
            write_threads: None,
            n_threads: None,
            log_level: Some("info".into()),
            read_chunk_size: Some(50_000),
            window_coefficient: Some(4.0),
            cache_enabled: Some(true),
        }
    }

    pub fn apply_key(&mut self, key: &str, value: &str) -> Result<(), String> {
        let field = resolve_field(key).ok_or_else(|| format!("未知配置项: {key}"))?;
        field_set(self, field, value)
    }
}

/// 配置项元数据（供 `env info`）。
#[derive(Debug, Clone, Copy)]
pub struct KeyInfo {
    pub canonical: &'static str,
    pub default_display: &'static str,
    pub description: &'static str,
}

const KEY_INFOS: &[KeyInfo] = &[
    KeyInfo {
        canonical: "shard.size.mb",
        default_display: "16",
        description: "Parquet 分片大小 (MB)",
    },
    KeyInfo {
        canonical: "read.threads",
        default_display: "1 (未设置时)",
        description: "read/collect IO 读线程数",
    },
    KeyInfo {
        canonical: "write.threads",
        default_display: "3 (未设置时)",
        description: "read/collect IO 写线程数",
    },
    KeyInfo {
        canonical: "shuffle.partitions",
        default_display: "未设置",
        description: "全局 shuffle 并行度 (n_threads)",
    },
    KeyInfo {
        canonical: "log.level",
        default_display: "info",
        description: "日志级别 debug|info|warn",
    },
    KeyInfo {
        canonical: "read.chunk.size",
        default_display: "50000",
        description: "CSV 读取批大小（行）",
    },
    KeyInfo {
        canonical: "window.coefficient",
        default_display: "4.0",
        description: "IO 窗口系数",
    },
    KeyInfo {
        canonical: "cache.enabled",
        default_display: "true",
        description: "SQL SELECT 阶段缓存",
    },
];

/// 工作区 env 存储。
#[derive(Debug, Clone)]
pub struct WorkspaceEnv {
    workspace: PathBuf,
    config: EnvConfig,
}

impl WorkspaceEnv {
    pub fn config_path(workspace: &Path) -> PathBuf {
        workspace.join("env.toml")
    }

    pub fn workspace(&self) -> &Path {
        &self.workspace
    }

    pub fn config(&self) -> &EnvConfig {
        &self.config
    }

    pub fn config_mut(&mut self) -> &mut EnvConfig {
        &mut self.config
    }

    pub fn key_infos() -> &'static [KeyInfo] {
        KEY_INFOS
    }

    /// 创建 workspace 目录；无 env.toml 则写入默认值。
    pub fn ensure(workspace: &Path) -> Result<Self, String> {
        std::fs::create_dir_all(workspace)
            .map_err(|e| format!("无法创建工作区 {}: {e}", workspace.display()))?;
        let path = Self::config_path(workspace);
        if path.exists() {
            Self::load(workspace)
        } else {
            let env = Self {
                workspace: workspace.to_path_buf(),
                config: EnvConfig::defaults(),
            };
            env.save()?;
            Ok(env)
        }
    }

    pub fn load(workspace: &Path) -> Result<Self, String> {
        let path = Self::config_path(workspace);
        if !path.exists() {
            return Ok(Self {
                workspace: workspace.to_path_buf(),
                config: EnvConfig::default(),
            });
        }
        let content =
            std::fs::read_to_string(&path).map_err(|e| format!("读取 env.toml 失败: {e}"))?;
        if content.trim().is_empty() {
            return Ok(Self {
                workspace: workspace.to_path_buf(),
                config: EnvConfig::default(),
            });
        }
        let config: EnvConfig =
            toml::from_str(&content).map_err(|e| format!("解析 env.toml 失败: {e}"))?;
        Ok(Self {
            workspace: workspace.to_path_buf(),
            config,
        })
    }

    pub fn save(&self) -> Result<(), String> {
        std::fs::create_dir_all(&self.workspace)
            .map_err(|e| format!("无法创建工作区 {}: {e}", self.workspace.display()))?;
        let path = Self::config_path(&self.workspace);
        let content =
            toml::to_string_pretty(&self.config).map_err(|e| format!("序列化 env.toml 失败: {e}"))?;
        std::fs::write(&path, content).map_err(|e| format!("写入 env.toml 失败: {e}"))?;
        Ok(())
    }

    pub fn exists(workspace: &Path) -> bool {
        Self::config_path(workspace).exists()
    }

    pub fn init(workspace: &Path, force: bool) -> Result<Self, String> {
        std::fs::create_dir_all(workspace)
            .map_err(|e| format!("无法创建工作区 {}: {e}", workspace.display()))?;
        if Self::exists(workspace) && !force {
            return Err("env.toml 已存在，使用 --force 覆盖".into());
        }
        let env = Self {
            workspace: workspace.to_path_buf(),
            config: EnvConfig::defaults(),
        };
        env.save()?;
        Ok(env)
    }

    pub fn merge_from(&mut self, other: &EnvConfig) {
        if other.shard_size_mb.is_some() {
            self.config.shard_size_mb = other.shard_size_mb;
        }
        if other.read_threads.is_some() {
            self.config.read_threads = other.read_threads;
        }
        if other.write_threads.is_some() {
            self.config.write_threads = other.write_threads;
        }
        if other.n_threads.is_some() {
            self.config.n_threads = other.n_threads;
        }
        if other.log_level.is_some() {
            self.config.log_level = other.log_level.clone();
        }
        if other.read_chunk_size.is_some() {
            self.config.read_chunk_size = other.read_chunk_size;
        }
        if other.window_coefficient.is_some() {
            self.config.window_coefficient = other.window_coefficient;
        }
    }

    pub fn get(&self, key: &str) -> Result<Option<String>, String> {
        let field = resolve_field(key).ok_or_else(|| format!("未知配置项: {key}"))?;
        Ok(Some(field_get(&self.config, field)))
    }

    pub fn set(&mut self, key: &str, value: &str) -> Result<(), String> {
        let field = resolve_field(key).ok_or_else(|| format!("未知配置项: {key}"))?;
        field_set(&mut self.config, field, value)?;
        self.save()
    }

    pub fn list_pairs(&self) -> Vec<(&'static str, String)> {
        KEY_INFOS
            .iter()
            .map(|info| {
                let field = resolve_field(info.canonical).expect("canonical key");
                (info.canonical, field_get(&self.config, field))
            })
            .collect()
    }
}

#[derive(Clone, Copy)]
enum EnvField {
    ShardSizeMb,
    ReadThreads,
    WriteThreads,
    NThreads,
    LogLevel,
    ReadChunkSize,
    WindowCoefficient,
    CacheEnabled,
}

fn resolve_field(key: &str) -> Option<EnvField> {
    match canonical_key(key)? {
        "shard.size.mb" => Some(EnvField::ShardSizeMb),
        "read.threads" => Some(EnvField::ReadThreads),
        "write.threads" => Some(EnvField::WriteThreads),
        "shuffle.partitions" => Some(EnvField::NThreads),
        "log.level" => Some(EnvField::LogLevel),
        "read.chunk.size" => Some(EnvField::ReadChunkSize),
        "window.coefficient" => Some(EnvField::WindowCoefficient),
        "cache.enabled" => Some(EnvField::CacheEnabled),
        _ => None,
    }
}

/// 将别名 key 归一化为 canonical 名。
pub fn canonical_key(key: &str) -> Option<&'static str> {
    match key.trim().to_ascii_lowercase().as_str() {
        "shard.size.mb" | "elephant.shard.size.mb" => Some("shard.size.mb"),
        "read.threads" | "elephant.read.threads" => Some("read.threads"),
        "write.threads" | "elephant.write.threads" => Some("write.threads"),
        "shuffle.partitions"
        | "elephant.shuffle.partitions"
        | "spark.sql.shuffle.partitions" => Some("shuffle.partitions"),
        "log.level" | "elephant.log.level" => Some("log.level"),
        "read.chunk.size" | "elephant.read.chunk.size" => Some("read.chunk.size"),
        "window.coefficient" | "elephant.window.coefficient" => Some("window.coefficient"),
        "cache.enabled" | "elephant.cache.enabled" => Some("cache.enabled"),
        _ => None,
    }
}

fn field_get(cfg: &EnvConfig, field: EnvField) -> String {
    match field {
        EnvField::ShardSizeMb => cfg
            .shard_size_mb
            .map(|v| v.to_string())
            .unwrap_or_else(|| "-".into()),
        EnvField::ReadThreads => cfg
            .read_threads
            .map(|v| v.to_string())
            .unwrap_or_else(|| "-".into()),
        EnvField::WriteThreads => cfg
            .write_threads
            .map(|v| v.to_string())
            .unwrap_or_else(|| "-".into()),
        EnvField::NThreads => cfg
            .n_threads
            .map(|v| v.to_string())
            .unwrap_or_else(|| "-".into()),
        EnvField::LogLevel => cfg
            .log_level
            .clone()
            .unwrap_or_else(|| "-".into()),
        EnvField::ReadChunkSize => cfg
            .read_chunk_size
            .map(|v| v.to_string())
            .unwrap_or_else(|| "-".into()),
        EnvField::WindowCoefficient => cfg
            .window_coefficient
            .map(|v| v.to_string())
            .unwrap_or_else(|| "-".into()),
        EnvField::CacheEnabled => cfg
            .cache_enabled
            .map(|v| v.to_string())
            .unwrap_or_else(|| "-".into()),
    }
}

fn field_set(cfg: &mut EnvConfig, field: EnvField, value: &str) -> Result<(), String> {
    let value = value.trim();
    match field {
        EnvField::ShardSizeMb => {
            cfg.shard_size_mb = Some(value.parse().map_err(|_| "shard.size.mb 须为正整数")?);
        }
        EnvField::ReadThreads => {
            cfg.read_threads = Some(value.parse().map_err(|_| "read.threads 须为正整数")?);
        }
        EnvField::WriteThreads => {
            cfg.write_threads = Some(value.parse().map_err(|_| "write.threads 须为正整数")?);
        }
        EnvField::NThreads => {
            cfg.n_threads = Some(value.parse().map_err(|_| "shuffle.partitions 须为正整数")?);
        }
        EnvField::LogLevel => {
            cfg.log_level = Some(value.to_string());
        }
        EnvField::ReadChunkSize => {
            cfg.read_chunk_size = Some(value.parse().map_err(|_| "read.chunk.size 须为正整数")?);
        }
        EnvField::WindowCoefficient => {
            cfg.window_coefficient = Some(value.parse().map_err(|_| "window.coefficient 须为数字")?);
        }
        EnvField::CacheEnabled => {
            cfg.cache_enabled = Some(parse_bool(value)?);
        }
    }
    Ok(())
}

fn parse_bool(value: &str) -> Result<bool, String> {
    match value.to_ascii_lowercase().as_str() {
        "true" | "1" | "yes" | "on" => Ok(true),
        "false" | "0" | "no" | "off" => Ok(false),
        _ => Err(format!("布尔值无效: {value}")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalize_keys() {
        assert_eq!(canonical_key("elephant.read.threads"), Some("read.threads"));
        assert_eq!(
            canonical_key("spark.sql.shuffle.partitions"),
            Some("shuffle.partitions")
        );
    }
}
