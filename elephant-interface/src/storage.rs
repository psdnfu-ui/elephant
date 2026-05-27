//! 数据存储 trait — 可插拔的读写接口。
//!
//! 内置实现：[elephant_storage::csv_io]
//! 外部可实现：[s3], [http], [kafka], [oss], [hdfs] 等。

use std::collections::HashMap;

use polars::prelude::*;

use crate::config::{SourceDef, TargetDef};
use crate::error::PipelineError;

/// 数据读取源接口。
pub trait DataReader: Send + Sync {
    /// 读取为 DataFrame（Eager 模式）。
    fn read(&self, source: &crate::config::SourceDef) -> Result<DataFrame, PipelineError>;
    /// 读取为 LazyFrame（Lazy/Streaming 模式）。
    fn read_lazy(&self, source: &SourceDef) -> Result<LazyFrame, PipelineError>;
    /// 该源类型是否支持 glob 通配符。
    fn supports_glob(&self) -> bool { true }
}

/// 数据写入目标接口。
pub trait DataWriter: Send + Sync {
    /// 写入 DataFrame。
    fn write_df(&self, df: &mut DataFrame, target: &TargetDef) -> Result<(), PipelineError>;
    /// 流式写入 LazyFrame（sink_csv 等价）。
    fn sink_lf(&self, lf: LazyFrame, target: &TargetDef) -> Result<(), PipelineError>;
}


/// 存储插件元信息 — 每个读写器实现此 trait 以获得自描述能力。
pub trait StoragePlugin: DataReader + DataWriter {
    /// 插件名称（用于注册和日志）。
    fn plugin_name(&self) -> &'static str;
    /// 插件版本。
    fn plugin_version(&self) -> &'static str { "0.1.0" }
    /// 支持的能力列表。
    fn capabilities(&self) -> Vec<&'static str> { vec!["read", "write"] }
}

/// I/O 注册表 — 按 source_type 查找 Reader/Writer。
pub struct IoRegistry {
    readers: HashMap<String, Box<dyn DataReader>>,
    writers: HashMap<String, Box<dyn DataWriter>>,
}

impl IoRegistry {
    pub fn new() -> Self {
        Self { readers: HashMap::new(), writers: HashMap::new() }
    }

    /// 注册一个读取器。
    pub fn register_reader(&mut self, kind: &str, reader: Box<dyn DataReader>) {
        self.readers.insert(kind.to_string(), reader);
    }

    /// 注册一个写入器。
    pub fn register_writer(&mut self, kind: &str, writer: Box<dyn DataWriter>) {
        self.writers.insert(kind.to_string(), writer);
    }

    /// 获取读取器。
    pub fn get_reader(&self, kind: &str) -> Option<&dyn DataReader> {
        self.readers.get(kind).map(|b| b.as_ref())
    }

    /// 获取写入器。
    pub fn get_writer(&self, kind: &str) -> Option<&dyn DataWriter> {
        self.writers.get(kind).map(|b| b.as_ref())
    }
}

impl Default for IoRegistry {
    fn default() -> Self { Self::new() }
}
