//! dry-run 模拟运行（Arrow 版本，简化）。

use elephant_common::error::PipelineError;
use elephant_config::config::PipelineConfig;

pub fn dry_run_pipeline(_config: &PipelineConfig) -> Result<(), PipelineError> {
    Ok(())
}
