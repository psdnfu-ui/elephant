//! 分片并行处理模块。

mod map;
mod partition;
mod pipeline;
mod single;

pub use map::{shard_map, MapConfig, OutputMode};
pub use partition::{partition_indices, partition_paths, partition_paths_by_size};
pub use pipeline::{shard_pipeline, ShardPipelineParams};
pub use single::shard_map_single_with_fn;
