//! read 算子专属远程下载 + 本地路径解析。

use std::fs;
use std::path::{Path, PathBuf};

use elephant_common::error::PipelineError;
use elephant_common::config::SourceDef;
use elephant_storage::{remote_io, source_resolver};

/// 解析 read 源文件：远程 SFTP/FTP 下载后走本地 glob/解压逻辑。
pub fn resolve_read_files(source: &SourceDef, temp_dir: &Path) -> Result<Vec<PathBuf>, PipelineError> {
    let local_path = if let Some(ref remote_name) = source.remote {
        let remote_path = source
            .remote_path
            .as_deref()
            .filter(|p| !p.is_empty())
            .unwrap_or(source.path.as_str());
        let local = temp_dir.join(
            Path::new(remote_path)
                .file_name()
                .map(|s| s.to_owned())
                .unwrap_or_else(|| std::ffi::OsStr::new("remote_download.csv").to_owned()),
        );
        if let Some(parent) = local.parent() {
            fs::create_dir_all(parent)?;
        }
        remote_io::download(remote_name, remote_path, &local)
            .map_err(|e| PipelineError::Config(format!("远程下载失败: {e}")))?;
        local
    } else {
        PathBuf::from(&source.path)
    };

    source_resolver::resolve_local_source_files_with_path(&local_path, source, temp_dir)
}
