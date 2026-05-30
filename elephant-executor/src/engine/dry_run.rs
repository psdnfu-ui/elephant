//! dry-run：仅预执行校验 + 打印报告。

use elephant_common::error::PipelineError;
use elephant_config::config::PipelineConfig;

use crate::engine::preflight::{handle_report, validate_pipeline};

pub fn dry_run_pipeline(config: &PipelineConfig) -> Result<(), PipelineError> {
    let (report, _) = validate_pipeline(config)?;
    handle_report(&report, false, true)?;
    Ok(())
}
