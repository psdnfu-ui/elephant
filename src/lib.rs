//! elephant — YAML 驱动的 CSV 数据处理流水线库。
//!
//! 公开模块供集成测试和外部使用。

pub mod config;
pub mod context;
pub mod crypto;
pub mod decompress;
pub mod error;
pub mod executor;
pub mod operations;
pub mod remote;
pub mod remote_io;
pub mod types;
