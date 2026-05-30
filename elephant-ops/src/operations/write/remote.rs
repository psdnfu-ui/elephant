//! write 算子专属远程上传。

use std::path::Path;

use elephant_common::error::PipelineError;
use elephant_config::config::TargetDef;
use elephant_storage::remote_io;

/// 将本地临时文件上传到远程目标（`target.path` 为远程路径）。
pub fn upload_write_target(
    target: &TargetDef,
    local_path: &Path,
) -> Result<(), PipelineError> {
    let remote_name = target
        .remote
        .as_deref()
        .ok_or_else(|| PipelineError::Config("write 远程上传缺少 target.remote".into()))?;
    remote_io::upload(remote_name, local_path, &target.path)
        .map_err(|e| PipelineError::Config(format!("远程上传失败: {e}")))
}
