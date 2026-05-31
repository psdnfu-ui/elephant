//! 工作区运行时配置（`{workspace}/env.toml`）。

mod config;

pub use config::{canonical_key, EnvConfig, KeyInfo, WorkspaceEnv};
