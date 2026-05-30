//! 数据存储 trait — 可插拔的读写接口（Arrow 版本）。

use std::collections::HashMap;

use arrow::datatypes::Schema;
use arrow::record_batch::RecordBatch;

use elephant_config::config::{SourceDef, TargetDef};
use elephant_common::error::PipelineError;

/// 数据读取源接口。
pub trait DataReader: Send + Sync {
    /// 读取为 RecordBatch 列表。
    fn read(&self, source: &SourceDef) -> Result<Vec<RecordBatch>, PipelineError>;
    /// 该源类型是否支持 glob 通配符。
    fn supports_glob(&self) -> bool { true }
    /// 该源类型是否支持压缩。
    fn supports_compression(&self) -> bool { false }
}

/// 数据写入目标接口。
pub trait DataWriter: Send + Sync {
    /// 写入 RecordBatch 列表。
    fn write(&self, target: &TargetDef, batches: &[RecordBatch], schema: &Schema) -> Result<(), PipelineError>;
    /// 是否支持输出列裁剪。
    fn supports_column_selection(&self) -> bool { true }
}

/// I/O 注册表 — 按 source_type / target_type 查找读写器。
pub struct IoRegistry {
    readers: HashMap<String, Box<dyn DataReader>>,
    writers: HashMap<String, Box<dyn DataWriter>>,
}

/// AGENTS 文档别名：组合读写能力的注册表。
pub type StorageBackend = IoRegistry;

impl IoRegistry {
    pub fn new() -> Self {
        Self { readers: HashMap::new(), writers: HashMap::new() }
    }

    pub fn register_reader(&mut self, name: &str, reader: Box<dyn DataReader>) {
        self.readers.insert(name.to_string(), reader);
    }

    pub fn register_writer(&mut self, name: &str, writer: Box<dyn DataWriter>) {
        self.writers.insert(name.to_string(), writer);
    }

    pub fn get_reader(&self, name: &str) -> Option<&dyn DataReader> {
        self.readers.get(name).map(|b| b.as_ref())
    }

    pub fn get_writer(&self, name: &str) -> Option<&dyn DataWriter> {
        self.writers.get(name).map(|b| b.as_ref())
    }
}

impl Default for IoRegistry {
    fn default() -> Self { Self::new() }
}
