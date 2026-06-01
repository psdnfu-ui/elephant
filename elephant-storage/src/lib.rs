//! elephant-storage — 数据读写层（CSV / Parquet / SFTP）。
//!
//! - [crypto] — 密码加密
//! - [remote] — 远程连接管理
//! - [remote_io] — SFTP/FTP 传输
//! - [decompress] — 压缩解压
//! - [storage] — DataReader/DataWriter 读写 trait
//! - [csv_io] — CSV/Parquet 读写实现

pub mod catalog;
pub mod crypto;
pub mod env;
pub mod remote;
pub mod remote_io;
pub mod decompress;
pub mod storage;
pub mod csv_io;
pub mod batch_stream;
pub mod source_resolver;
pub mod glob_capture;

pub use glob_capture::{glob_captures, glob_wildcard_count};

pub use storage::{DataReader, DataWriter, IoRegistry, StorageBackend};
pub use catalog::{ShardMoveStats, WorkspaceCatalog};
pub use env::{EnvConfig, KeyInfo, WorkspaceEnv};

/// 获取默认 I/O 注册表（CSV + Parquet）。
pub fn default_io_registry() -> IoRegistry {
    let mut r = IoRegistry::new();
    r.register_reader("csv", Box::new(csv_io::CsvReader));
    r.register_writer("csv", Box::new(csv_io::CsvWriter));
    r.register_reader("parquet", Box::new(csv_io::ParquetReader));
    r.register_writer("parquet", Box::new(csv_io::ParquetWriter));
    r
}
