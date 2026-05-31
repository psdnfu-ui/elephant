//! 源路径解析：glob、目录扫描、压缩解压（仅本地，不含远程）。

use std::fs;
use std::path::{Path, PathBuf};

use glob::glob;

use elephant_common::error::PipelineError;
use elephant_common::config::SourceDef;

use crate::decompress;

const REMOTE_ONLY_READ_MSG: &str = "远程源仅 read 算子支持，请使用 operation: read";

/// 解析 source 定义对应的本地文件列表（glob / 解压，不含远程下载）。
pub fn resolve_local_source_files(
    source: &SourceDef,
    temp_dir: &Path,
) -> Result<Vec<PathBuf>, PipelineError> {
    if source.remote.is_some() {
        return Err(PipelineError::Config(REMOTE_ONLY_READ_MSG.into()));
    }
    resolve_local_source_files_with_path(&PathBuf::from(&source.path), source, temp_dir)
}

/// 从已确定的本地路径解析文件列表（glob / 解压）。
pub fn resolve_local_source_files_with_path(
    local_path: &Path,
    source: &SourceDef,
    temp_dir: &Path,
) -> Result<Vec<PathBuf>, PipelineError> {
    if let Some(ref fmt) = source.compression {
        let out_dir = temp_dir.join("decompressed");
        if local_path.is_file() {
            decompress::decompress_archive(local_path, &out_dir, fmt)
        } else if source.glob
            || local_path.to_string_lossy().contains('*')
            || local_path.to_string_lossy().contains('?')
        {
            decompress_glob_files(local_path, source.glob, fmt, &out_dir)
        } else if local_path.is_dir() {
            decompress_dir_files(local_path, fmt, &out_dir)
        } else {
            decompress::decompress_archive(local_path, &out_dir, fmt)
        }
    } else {
        collect_paths(local_path, source.glob, Some(source.source_type.as_str()))
    }
}

fn decompress_glob_files(
    pattern_path: &Path,
    glob_flag: bool,
    format: &str,
    out_dir: &Path,
) -> Result<Vec<PathBuf>, PipelineError> {
    let pattern = pattern_path.to_string_lossy();
    let inputs = if glob_flag || pattern.contains('*') || pattern.contains('?') {
        collect_glob_paths(pattern_path)?
    } else {
        vec![pattern_path.to_path_buf()]
    };
    let mut all = Vec::new();
    for (i, input) in inputs.iter().enumerate() {
        let sub = out_dir.join(format!("item_{i:04}"));
        all.extend(decompress::decompress_archive(input, &sub, format)?);
    }
    all.sort();
    all.dedup();
    Ok(all)
}

fn decompress_dir_files(dir: &Path, format: &str, out_dir: &Path) -> Result<Vec<PathBuf>, PipelineError> {
    let mut all = Vec::new();
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        if !entry.metadata()?.is_file() {
            continue;
        }
        let sub = out_dir.join(
            entry
                .path()
                .file_stem()
                .map(|s| s.to_owned())
                .unwrap_or_else(|| std::ffi::OsStr::new("f").to_owned()),
        );
        all.extend(decompress::decompress_archive(&entry.path(), &sub, format)?);
    }
    all.sort();
    Ok(all)
}

pub fn collect_paths(
    path: &Path,
    glob_flag: bool,
    source_type: Option<&str>,
) -> Result<Vec<PathBuf>, PipelineError> {
    let path_str = path.to_string_lossy();
    if glob_flag || path_str.contains('*') || path_str.contains('?') {
        collect_glob_paths(path)
    } else if path.is_dir() {
        collect_dir(path, source_type)
    } else {
        Ok(vec![path.to_path_buf()])
    }
}

pub fn collect_glob_paths(pattern: &Path) -> Result<Vec<PathBuf>, PipelineError> {
    let pattern_str = pattern.to_string_lossy();
    let mut files: Vec<PathBuf> = glob(&pattern_str)
        .map_err(|e| PipelineError::Config(format!("glob 模式无效 '{pattern_str}': {e}")))?
        .filter_map(|p| p.ok())
        .filter(|p| p.is_file())
        .collect();
    files.sort();
    if files.is_empty() {
        return Err(PipelineError::Config(format!(
            "glob 模式 '{pattern_str}' 没有匹配到任何文件"
        )));
    }
    Ok(files)
}

fn collect_dir(dir: &Path, source_type: Option<&str>) -> Result<Vec<PathBuf>, PipelineError> {
    let ext = match source_type {
        Some("parquet") => "parquet",
        _ => "csv",
    };
    let mut files: Vec<PathBuf> = Vec::new();
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        if entry.metadata()?.is_file()
            && entry
                .path()
                .extension()
                .and_then(|e| e.to_str())
                .map(|e| e.eq_ignore_ascii_case(ext))
                .unwrap_or(false)
        {
            files.push(entry.path());
        }
    }
    files.sort();
    Ok(files)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reject_remote_in_local_resolver() {
        let source = SourceDef {
            source_type: "csv".into(),
            path: "/tmp/x.csv".into(),
            has_header: true,
            separator: ",".into(),
            schema: None,
            schema_ref: None,
            column_names: None,
            remote: Some("myserver".into()),
            remote_path: Some("/data/x.csv".into()),
            glob: false,
            align_columns: false,
            compression: None,
            path_columns: None,
        };
        let err = resolve_local_source_files(&source, Path::new("/tmp"))
            .unwrap_err()
            .to_string();
        assert!(err.contains("read 算子"));
    }
}
