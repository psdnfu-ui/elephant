//! elephant-executor — 流水线执行引擎（Arrow 版本）。

pub mod engine;
pub mod executor;

pub use engine::preflight::{validate_pipeline, ValidationReport};
pub use executor::{DefaultPipelineRunner, PipelineRunner, run_pipeline, run_pipeline_from_str};
