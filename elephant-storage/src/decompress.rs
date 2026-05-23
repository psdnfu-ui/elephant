//! 归档/压缩文件解压。
//!
//! 支持格式：tar / tar.gz / tgz / zip / zstd / tar.zst
//! 解压到指定目录，配合 glob 读取归档内所有 CSV。

use std::fs;
use std::io::{self, BufReader};
use std::path::{Path, PathBuf};

use elephant_interface::error::PipelineError;

/// 解压归档文件到输出目录。
///
/// `format`: "tar" | "tar.gz" | "tgz" | "zip" | "zstd" | "tar.zst" | "gz"
pub fn decompress_archive(
    input_path: &Path,
    output_dir: &Path,
    format: &str,
) -> Result<Vec<PathBuf>, PipelineError> {
    fs::create_dir_all(output_dir)
        .map_err(|e| PipelineError::Config(format!("创建解压目录失败: {e}")))?;

    match format.to_lowercase().as_str() {
        "tar" => extract_tar(input_path, output_dir),
        "tar.gz" | "tgz" => extract_tar_gz(input_path, output_dir),
        "zip" => extract_zip(input_path, output_dir),
        "zstd" => extract_zstd(input_path, output_dir, "zst"),
        "gz" => extract_zstd(input_path, output_dir, "gz"),
        "tar.zst" => extract_tar_zst(input_path, output_dir),
        other => Err(PipelineError::Config(format!(
            "不支持的压缩格式: '{other}'，支持 tar / tar.gz / tgz / zip / zstd / tar.zst / gz"
        ))),
    }
}

// ── tar ──

pub fn extract_tar(input_path: &Path, output_dir: &Path) -> Result<Vec<PathBuf>, PipelineError> {
    let file = fs::File::open(input_path)
        .map_err(|e| PipelineError::Config(format!("打开 tar 文件失败: {e}")))?;
    let mut archive = tar::Archive::new(file);
    archive
        .unpack(output_dir)
        .map_err(|e| PipelineError::Config(format!("解压 tar 失败: {e}")))?;
    list_csv_files(output_dir)
}

// ── tar.gz / tgz ──

pub fn extract_tar_gz(input_path: &Path, output_dir: &Path) -> Result<Vec<PathBuf>, PipelineError> {
    let file = fs::File::open(input_path)
        .map_err(|e| PipelineError::Config(format!("打开 tar.gz 文件失败: {e}")))?;
    let gz = flate2::read::GzDecoder::new(file);
    let mut archive = tar::Archive::new(gz);
    archive
        .unpack(output_dir)
        .map_err(|e| PipelineError::Config(format!("解压 tar.gz 失败: {e}")))?;
    list_csv_files(output_dir)
}

// ── zip ──

pub fn extract_zip(input_path: &Path, output_dir: &Path) -> Result<Vec<PathBuf>, PipelineError> {
    let file = fs::File::open(input_path)
        .map_err(|e| PipelineError::Config(format!("打开 zip 文件失败: {e}")))?;
    let mut archive = zip::ZipArchive::new(file)
        .map_err(|e| PipelineError::Config(format!("读取 zip 失败: {e}")))?;

    for i in 0..archive.len() {
        let mut entry = archive
            .by_index(i)
            .map_err(|e| PipelineError::Config(format!("读取 zip entry 失败: {e}")))?;
        let out_path = output_dir.join(entry.name());
        if entry.is_dir() {
            fs::create_dir_all(&out_path).ok();
        } else {
            if let Some(parent) = out_path.parent() {
                fs::create_dir_all(parent).ok();
            }
            let mut out_file = fs::File::create(&out_path)
                .map_err(|e| PipelineError::Config(format!("创建解压文件失败: {e}")))?;
            io::copy(&mut entry, &mut out_file)
                .map_err(|e| PipelineError::Config(format!("写解压文件失败: {e}")))?;
        }
    }
    list_csv_files(output_dir)
}

// ── zstd / gz 单文件解压 ──

/// 解压单文件压缩（zstd 或 gzip），输出文件名去掉后缀。
/// `suffix`: "zst" 或 "gz"
pub fn extract_zstd(input_path: &Path, output_dir: &Path, suffix: &str) -> Result<Vec<PathBuf>, PipelineError> {
    let file = fs::File::open(input_path)
        .map_err(|e| PipelineError::Config(format!("打开压缩文件失败: {e}")))?;
    let buf = BufReader::new(file);

    let _out_path = if suffix == "gz" {
        // gzip 解压
        let mut decoder = flate2::read::GzDecoder::new(buf);
        let stem = input_path
            .file_stem()
            .and_then(|s| s.to_str())
            .unwrap_or("decompressed");
        let out = output_dir.join(stem);
        let mut out_file = fs::File::create(&out)
            .map_err(|e| PipelineError::Config(format!("创建解压文件失败: {e}")))?;
        io::copy(&mut decoder, &mut out_file)
            .map_err(|e| PipelineError::Config(format!("gzip 解压失败: {e}")))?;
        out
    } else {
        // zstd 解压
        let mut decoder = zstd::stream::read::Decoder::new(buf)
            .map_err(|e| PipelineError::Config(format!("zstd 解码失败: {e}")))?;
        let stem = input_path
            .file_stem()
            .and_then(|s| s.to_str())
            .unwrap_or("decompressed");
        let out = output_dir.join(stem);
        let mut out_file = fs::File::create(&out)
            .map_err(|e| PipelineError::Config(format!("创建解压文件失败: {e}")))?;
        io::copy(&mut decoder, &mut out_file)
            .map_err(|e| PipelineError::Config(format!("zstd 解压失败: {e}")))?;
        out
    };

    // 只返回 CSV 文件
    let mut files = Vec::new();
    list_csv_files_recursive(output_dir, &mut files)?;
    Ok(files)
}

// ── tar.zst ──

fn extract_tar_zst(input_path: &Path, output_dir: &Path) -> Result<Vec<PathBuf>, PipelineError> {
    let file = fs::File::open(input_path)
        .map_err(|e| PipelineError::Config(format!("打开 tar.zst 文件失败: {e}")))?;
    let buf = BufReader::new(file);
    let decoder = zstd::stream::read::Decoder::new(buf)
        .map_err(|e| PipelineError::Config(format!("zstd 解码失败: {e}")))?;
    let mut archive = tar::Archive::new(decoder);
    archive
        .unpack(output_dir)
        .map_err(|e| PipelineError::Config(format!("解压 tar.zst 失败: {e}")))?;
    list_csv_files(output_dir)
}

// ── 辅助：列出 CSV 文件 ──

fn list_csv_files(dir: &Path) -> Result<Vec<PathBuf>, PipelineError> {
    let mut files = Vec::new();
    list_csv_files_recursive(dir, &mut files)?;
    if files.is_empty() {
        return Err(PipelineError::Config(format!(
            "解压目录 '{}' 中未找到 CSV 文件",
            dir.display()
        )));
    }
    files.sort();
    Ok(files)
}

fn list_csv_files_recursive(dir: &Path, files: &mut Vec<PathBuf>) -> Result<(), PipelineError> {
    let entries = fs::read_dir(dir)
        .map_err(|e| PipelineError::Config(format!("读取解压目录失败: {e}")))?;
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            list_csv_files_recursive(&path, files)?;
        } else if path.extension().map(|e| e == "csv").unwrap_or(false) {
            files.push(path);
        }
    }
    Ok(())
}
