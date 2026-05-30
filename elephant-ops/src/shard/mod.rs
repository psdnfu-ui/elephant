//! 分片并行处理模块。

mod process;
mod single;
mod transform;

pub use process::shard_process;
pub use single::shard_map_single_with_fn;
pub use transform::{partition_paths, shard_transform};
