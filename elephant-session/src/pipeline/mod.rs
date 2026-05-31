//! 流水线执行引擎。

mod checkpoint;
mod preflight;
mod runner;

pub use checkpoint::{Checkpoint, CompletedStep, checkpoint_path, load_checkpoint, pipeline_sha256, save_checkpoint};
pub use preflight::{ValidationReport, handle_report, merge_acked_warnings, validate_pipeline};
pub use runner::{run_pipeline, run_pipeline_from_str};
