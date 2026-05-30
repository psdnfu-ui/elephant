//! 分片并行处理模块。

mod partition;
mod process;
mod single;
mod transform;

pub use partition::{partition_indices, partition_paths, partition_paths_by_size};
pub use process::shard_process;
pub use single::shard_map_single_with_fn;
pub use transform::shard_transform;
