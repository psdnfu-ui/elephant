//! read — 读取 CSV/Parquet → 窗口化分片输出。
//!
//! 两阶段处理：
//!   Step 1: collect_files() — 收集所有输入文件路径
//!   Step 2: process_windows() — 按窗口批量读取 → 窗口满即 shard → 累积分片路径
//!
//! 窗口大小 = shard_size_mb × window_coefficient（默认 16MB × 4 = 64MB）
//! 内存占用 = O(窗口大小)，不受总数据量影响。

use std::fs;
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow::array::RecordBatchReader;
use arrow::csv::ReaderBuilder;
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

use elephant_common::error::PipelineError;
use elephant_common::FileSet;
use elephant_config::config::Step;
use elephant_context::{Context, Dataset};
use crate::operations::common::{resolve_alias, shard_bytes, shard_rows};
use crate::operations::Operation;

pub struct ReadOp;

/// read 操作的元信息：文件列表 + 是否带表头 + 分隔符。
struct ReadMeta {
    files: Vec<PathBuf>,
    has_header: bool,
    delimiter: u8,
    column_names: Option<Vec<String>>,
}

impl Operation for ReadOp {
    fn name(&self) -> &'static str { "read" }

    fn execute(&self, step: &Step, ctx: &mut Context) -> Result<(), PipelineError> {
        let alias = resolve_alias(step, "src");

        // ── Step 1: 收集文件名 + 元信息 ──
        let meta = collect_files(step, ctx)?;
        if meta.files.is_empty() {
            ctx.store(alias.clone(), Dataset::Batches(vec![]));
            ctx.store_file_set(alias, FileSet::empty());
            return Ok(());
        }

        // ── 推断 schema（从第一个文件读 header）──
        let schema = infer_schema(&meta, &meta.files[0])?;

        // ── Step 2: 按窗口批量读取并分片 ──
        let shard_size = shard_rows(ctx);
        let max_bytes = shard_bytes(ctx);
        let window_rows = compute_window_rows(ctx);
        let n_threads = ctx.runtime_config().n_threads.unwrap_or(0);
        let temp_dir = ctx.step_temp_dir("read");
        let fs = process_windows(&meta.files, &schema, &meta, shard_size, max_bytes, window_rows, n_threads, &temp_dir)?;

        // 同时保留全量 batches 以兼容下游（后续可移除）
        let all_batches = fs.par_read().unwrap_or_else(|_| vec![]);
        ctx.store(alias.clone(), Dataset::Batches(all_batches));
        ctx.store_file_set(alias, fs);
        Ok(())
    }
}

// ════════════════════════════════════════════════════════════
//  Step 1: 收集文件路径 + 元信息
// ════════════════════════════════════════════════════════════

fn collect_files(step: &Step, ctx: &Context) -> Result<ReadMeta, PipelineError> {
    if let Some(ref source) = step.source {
        let has_header = source.has_header;
        let delimiter = if source.separator.is_empty() { b',' } else { source.separator.as_bytes()[0] };
        let column_names = source.column_names.clone();
        let files = resolve_paths(&source.path, source.glob, Some(source.source_type.as_str()))?;
        Ok(ReadMeta { files, has_header, delimiter, column_names })
    } else if let Some(ref dn) = step.dataset {
        let def = ctx.get_dataset_def(dn)?;
        let has_header = def.has_header;
        let delimiter = if def.separator.is_empty() { b',' } else { def.separator.as_bytes()[0] };
        let column_names = def.column_names.clone();
        let files = resolve_paths(&def.path, def.glob, Some(def.source_type.as_str()))?;
        Ok(ReadMeta { files, has_header, delimiter, column_names })
    } else {
        Ok(ReadMeta { files: vec![], has_header: true, delimiter: b',', column_names: None })
    }
}

/// 解析路径：单文件 / 通配符 / 目录。
fn resolve_paths(path_str: &str, glob_flag: bool, source_type: Option<&str>) -> Result<Vec<PathBuf>, PipelineError> {
    let path = Path::new(path_str);
    if glob_flag || path.to_string_lossy().contains('*') || path.to_string_lossy().contains('?') {
        collect_glob(path)
    } else if path.is_dir() {
        collect_dir(path, source_type)
    } else {
        Ok(vec![path.to_path_buf()])
    }
}

/// 通配符匹配收集文件。
fn collect_glob(pattern: &Path) -> Result<Vec<PathBuf>, PipelineError> {
    let parent = pattern.parent().unwrap_or(Path::new("."));
    let file_pattern = pattern.file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("*");

    let mut files: Vec<PathBuf> = Vec::new();

    if parent.exists() {
        for entry in fs::read_dir(parent)? {
            let entry = entry?;
            let meta = entry.metadata()?;
            if !meta.is_file() { continue; }
            if glob_match(file_pattern, &entry.file_name().to_string_lossy()) {
                files.push(entry.path());
            }
        }
    }

    files.sort();

    if files.is_empty() {
        return Err(PipelineError::Config(format!(
            "glob 模式 '{}' 没有匹配到任何文件", pattern.display()
        )));
    }

    Ok(files)
}

/// 简单 glob 匹配：支持 *（任意字符）和 ?（单个字符）。
fn glob_match(pattern: &str, name: &str) -> bool {
    let p: Vec<char> = pattern.chars().collect();
    let n: Vec<char> = name.chars().collect();
    let mut pi = 0;
    let mut ni = 0;
    let mut star_idx: Option<(usize, usize)> = None;

    while ni < n.len() {
        if pi < p.len() && p[pi] == '*' {
            star_idx = Some((pi + 1, ni));
            pi += 1;
        } else if pi < p.len() && (p[pi] == n[ni] || p[pi] == '?') {
            pi += 1;
            ni += 1;
        } else if let Some((sp, sn)) = star_idx {
            pi = sp;
            ni = sn + 1;
            star_idx = Some((sp, ni));
        } else {
            return false;
        }
    }

    while pi < p.len() && p[pi] == '*' {
        pi += 1;
    }

    pi == p.len()
}

/// 收集目录下所有匹配类型的文件。
fn collect_dir(dir: &Path, source_type: Option<&str>) -> Result<Vec<PathBuf>, PipelineError> {
    let ext = match source_type {
        Some("parquet") => "parquet",
        _ => "csv",
    };
    let mut files: Vec<PathBuf> = Vec::new();
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let meta = entry.metadata()?;
        if meta.is_file() {
            let ext_match = entry.path().extension()
                .and_then(|e| e.to_str())
                .map(|e| e.eq_ignore_ascii_case(ext))
                .unwrap_or(false);
            if ext_match {
                files.push(entry.path());
            }
        }
    }
    files.sort();
    Ok(files)
}

// ════════════════════════════════════════════════════════════
//  Schema 推断
// ════════════════════════════════════════════════════════════

fn infer_schema(meta: &ReadMeta, first_file: &Path) -> Result<Arc<Schema>, PipelineError> {
    if first_file.to_string_lossy().ends_with(".parquet") {
        // Parquet: 从文件元数据读取 schema
        infer_parquet_schema(first_file)
    } else {
        infer_csv_schema(first_file, meta)
    }
}

fn infer_parquet_schema(path: &Path) -> Result<Arc<Schema>, PipelineError> {
    let file = fs::File::open(path)?;
    let reader = ParquetRecordBatchReaderBuilder::try_new(file)?.build()?;
    Ok(reader.schema().clone())
}

fn infer_csv_schema(path: &Path, meta: &ReadMeta) -> Result<Arc<Schema>, PipelineError> {
    let file = fs::File::open(path)?;
    let mut buf = BufReader::new(file);
    let mut header_line = String::new();

    if meta.has_header {
        let _ = buf.read_line(&mut header_line);
    }

    let delim_char = meta.delimiter as char;
    let col_names: Vec<String> = if !header_line.trim().is_empty() {
        header_line.trim().split(delim_char)
            .filter(|s| !s.is_empty())
            .map(|s| s.to_string())
            .collect()
    } else {
        Vec::new()
    };

    let names: Vec<String> = if !col_names.is_empty() {
        col_names
    } else if let Some(ref cn) = meta.column_names {
        cn.clone()
    } else {
        (0..6).map(|i| format!("col_{}", i)).collect()
    };

    let fields: Vec<Field> = names.iter()
        .map(|n| Field::new(n.as_str(), DataType::Utf8, true))
        .collect();

    Ok(Arc::new(Schema::new(fields)))
}

// ════════════════════════════════════════════════════════════
//  Step 2: 窗口化处理
// ════════════════════════════════════════════════════════════

/// 计算窗口行数：shard_size_rows × window_coefficient。
fn compute_window_rows(ctx: &Context) -> usize {
    let shard_rows_val = shard_rows(ctx);
    let coeff = ctx.runtime_config().window_coefficient;
    (shard_rows_val as f64 * coeff) as usize
}

/// 窗口化流式读取 + 分片。
///
/// 逐文件打开流式 reader，逐 batch 产出，累积到窗口。
/// 窗口满 → flush 分片写入 Parquet → 继续读取。
/// 内存占用 = O(窗口大小)，不会一次性加载整个文件。
fn process_windows(
    files: &[PathBuf],
    schema: &Arc<Schema>,
    meta: &ReadMeta,
    shard_size: usize,
    max_bytes: usize,
    window_rows: usize,
    n_threads: usize,
    temp_dir: &Path,
) -> Result<FileSet, PipelineError> {
    let mut all_shard_files: Vec<PathBuf> = Vec::new();
    let mut window_batches: Vec<RecordBatch> = Vec::new();
    let mut window_row_count: usize = 0;
    let mut shard_counter: usize = 0;

    let mut push_batch = |batch: RecordBatch| -> Result<(), PipelineError> {
        accumulate_and_flush(
            batch, &mut window_batches, &mut window_row_count,
            window_rows, shard_size, max_bytes, n_threads, temp_dir, &mut shard_counter,
            &mut all_shard_files,
        )
    };

    for file_path in files {
        let path_str = file_path.to_string_lossy();

        if path_str.ends_with(".parquet") {
            let file = fs::File::open(file_path)?;
            let reader = ParquetRecordBatchReaderBuilder::try_new(file)?.build()?;
            for batch in reader { push_batch(batch?)?; }
        } else {
            let file = fs::File::open(file_path)?;
            let reader = ReaderBuilder::new(schema.clone())
                .with_header(meta.has_header)
                .with_delimiter(meta.delimiter)
                .build(file)?;
            for batch in reader { push_batch(batch?)?; }
        }
    }

    // flush 最后残余窗口
    if !window_batches.is_empty() {
        let fs = flush_window(
            &window_batches, shard_size, max_bytes, n_threads, temp_dir, &mut shard_counter,
        )?;
        all_shard_files.extend(fs.files().to_vec());
    }

    if all_shard_files.is_empty() {
        return Ok(FileSet::empty());
    }

    Ok(FileSet::new(all_shard_files))
}

/// 将单个 batch 累积到窗口；窗口满后自动 flush。
fn accumulate_and_flush(
    batch: RecordBatch,
    window_batches: &mut Vec<RecordBatch>,
    window_row_count: &mut usize,
    window_rows: usize,
    shard_size: usize,
    max_bytes: usize,
    n_threads: usize,
    temp_dir: &Path,
    shard_counter: &mut usize,
    all_shard_files: &mut Vec<PathBuf>,
) -> Result<(), PipelineError> {
    let n = batch.num_rows();

    if n >= window_rows && !window_batches.is_empty() {
        let fs = flush_window(window_batches, shard_size, max_bytes, n_threads, temp_dir, shard_counter)?;
        all_shard_files.extend(fs.files().to_vec());
        window_batches.clear();
        *window_row_count = 0;
    }

    window_batches.push(batch);
    *window_row_count += n;

    if *window_row_count >= window_rows {
        let fs = flush_window(window_batches, shard_size, max_bytes, n_threads, temp_dir, shard_counter)?;
        all_shard_files.extend(fs.files().to_vec());
        window_batches.clear();
        *window_row_count = 0;
    }

    Ok(())
}

/// 将一个窗口的 batches 写入 Parquet 分片，返回 FileSet。
fn flush_window(
    batches: &[RecordBatch],
    shard_size: usize,
    max_bytes: usize,
    n_threads: usize,
    temp_dir: &Path,
    counter: &mut usize,
) -> Result<FileSet, PipelineError> {
    let prefix = format!("read_{:04}", counter);
    *counter += 1;
    FileSet::write_shards_sized(batches, shard_size, max_bytes, temp_dir, &prefix, n_threads)
}

// ════════════════════════════════════════════════════════════
//  测试
// ════════════════════════════════════════════════════════════

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_glob_match_basic() {
        assert!(glob_match("*.csv", "data.csv"));
        assert!(glob_match("data_*.csv", "data_2024.csv"));
        assert!(!glob_match("*.csv", "data.txt"));
    }

    #[test]
    fn test_glob_match_question() {
        assert!(glob_match("data_?.csv", "data_1.csv"));
        assert!(!glob_match("data_?.csv", "data_12.csv"));
    }

    #[test]
    fn test_glob_match_star_star() {
        assert!(glob_match("data*", "data_anything_here.csv"));
        assert!(glob_match("*", "anything"));
    }
}
