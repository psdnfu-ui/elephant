//! elephant-common — 公共基础类型。
//!
//! 提供：
//! - error: PipelineError 错误类型
//! - types: Polars 类型映射 (str_to_dtype, yaml_value_to_lit)
//! - file_set: 分片文件集合 (FileSet)

pub mod error;
pub mod types;
pub mod file_set;

pub use file_set::FileSet;
