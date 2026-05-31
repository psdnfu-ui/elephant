//! 流水线内部 IR 类型（physical 层 Step/SourceDef 等）。

mod ir;
pub mod hints;
pub mod pipeline;

pub use ir::*;
pub use hints::{PipelineHints, WriteMergeMode};
pub use pipeline::{CliRunArgs, PipelineConfig, TaskConfig, parse_config, parse_config_file};
