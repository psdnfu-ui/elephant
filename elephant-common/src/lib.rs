//! elephant-common — 公共基础类型。
//!
//! 提供：
//! - error: PipelineError 错误类型
//! - types: Polars 类型映射 (str_to_dtype, yaml_value_to_lit)
//! - file_set: 分片文件集合 (FileSet)

pub mod encoding;
pub mod error;
pub mod types;
pub mod file_set;
pub mod group_meta;
pub mod hash;
pub mod shard_writer;

pub use file_set::FileSet;
pub use group_meta::{AggMeta, GroupMeta};
pub use hash::hash_array_value;
pub use encoding::to_utf8;
pub use shard_writer::{channel_capacity, parquet_writer_props, write_parquet_batches, ShardWriter};
