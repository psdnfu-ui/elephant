//! elephant-storage — 数据读写层（csv/mysql/sftp）。
//!
//! 所有存储实现 [elephant_interface::storage::DataReader]/[elephant_interface::storage::DataWriter] trait。
//! 通过 [default_io_registry] 获取预配置的 I/O 注册表。
//!
//! 内置模块：
//! - [crypto] — 密码加密
//! - [remote] — 远程连接管理
//! - [remote_io] — SFTP/FTP 传输
//! - [decompress] — 压缩解压

pub mod crypto;
pub mod remote;
pub mod remote_io;
pub mod decompress;

use elephant_interface::storage::IoRegistry;

/// 预留 — csv 读写器（具体实现在 elephant-core 的 read/write 操作中）。
pub mod csv {
    use elephant_interface::config::{SourceDef, TargetDef};
    use elephant_interface::error::PipelineError;
    use elephant_interface::storage::{DataReader, DataWriter};
    use polars::prelude::*;

    pub struct CsvReader;
    pub struct CsvWriter;

    impl DataReader for CsvReader {
        fn read(&self, _: &SourceDef) -> Result<DataFrame, PipelineError> {
            Err(PipelineError::Config("CSV 读取整合中".into()))
        }
        fn read_lazy(&self, _: &SourceDef) -> Result<LazyFrame, PipelineError> {
            Err(PipelineError::Config("CSV 读取整合中".into()))
        }
    }

    impl DataWriter for CsvWriter {
        fn write_df(&self, _: &mut DataFrame, _: &TargetDef) -> Result<(), PipelineError> {
            Err(PipelineError::Config("CSV 写入整合中".into()))
        }
        fn sink_lf(&self, _: LazyFrame, _: &TargetDef) -> Result<(), PipelineError> {
            Err(PipelineError::Config("CSV 写入整合中".into()))
        }
    }
}

/// 获取默认 I/O 注册表。
pub fn default_io_registry() -> IoRegistry {
    let mut r = IoRegistry::new();
    r.register_reader("csv", Box::new(csv::CsvReader));
    r.register_writer("csv", Box::new(csv::CsvWriter));
    // mysql/remote 读写器预留
    r
}
