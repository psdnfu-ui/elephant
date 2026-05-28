//! elephant-core — 核心引擎。

#[path = "context.rs"]
pub mod context;
pub mod engine;
pub mod executor;
pub mod file_set;
pub mod hash_shard;
pub mod memory;
pub mod operations;

// 重导出接口类型
pub use elephant_interface::{config, error, types, CliRunArgs};
// 重导出存储类型
pub use elephant_storage::{crypto, remote, remote_io, decompress};
