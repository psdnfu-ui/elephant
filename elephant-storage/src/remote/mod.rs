//! 远程连接配置（持久化与结构体）。

pub mod config;

pub use config::{
    default_connect_timeout, default_max_retries, default_read_timeout, default_retry_delay,
    RemoteConfig, RemoteStore,
};
