//! read 操作：从 CSV 文件读取数据，支持 schema 类型指定。
//!
//! 大文件优化：根据 RuntimeConfig 设置 chunk_size、low_memory 等参数。
//! v0.9.0: 新增内存预估预警 —— 文件超过系统内存 50% 时输出警告。

use polars::prelude::*;
use std::collections::HashMap;
use std::sync::Arc;

use elephant_interface::config::{DatasetDef, PathColumnsConfig, Step};
use crate::context::{Context, Dataset, ExecutionMode, RuntimeConfig};
use elephant_interface::error::PipelineError;
use elephant_interface::types;

/// 读取 CSV 为 DataFrame，应用 schema。
pub(crate) fn read_csv_eager(
    path: &str,
    has_header: bool,
    sep: u8,
    schema: Option<Arc<Schema>>,
    cfg: &RuntimeConfig,
) -> Result<DataFrame, PipelineError> {
    let parse_opts = CsvParseOptions {
        separator: sep,
        ..Default::default()
    };
    let mut options = CsvReadOptions::default()
        .with_has_header(has_header)
        .with_parse_options(parse_opts)
        .with_chunk_size(cfg.read_chunk_size);

    if cfg.low_memory {
        options = options.with_low_memory(true);
    }

    if let Some(ref s) = schema {
        options = options.with_schema_overwrite(Some(s.clone()));
    }

    options
        .try_into_reader_with_file_path(Some(path.into()))?
        .finish()
        .map_err(PipelineError::Polars)
}

/// 读取 CSV 为 LazyFrame。
pub(crate) fn read_csv_lazy(
    path: &str,
    has_header: bool,
    sep: u8,
    schema: Option<Arc<Schema>>,
    cfg: &RuntimeConfig,
) -> Result<LazyFrame, PipelineError> {
    let lf = LazyCsvReader::new(path)
        .with_has_header(has_header)
        .with_separator(sep)
        .with_chunk_size(cfg.read_chunk_size);

    let lf = if cfg.low_memory {
        lf.with_low_memory(true)
    } else {
        lf
    };

    let lf = if let Some(ref s) = schema {
        lf.with_schema(Some(s.clone()))
    } else {
        lf
    };

    lf.finish().map_err(PipelineError::Polars)
}

// ══════════════════════════════════════════════════════════════
//  无表头列名推断
// ══════════════════════════════════════════════════════════════

/// 从 DatasetDef 获取有效的列名。
/// 优先级：column_names > schema_inline keys > schema 引用 keys。
pub(crate) fn get_effective_column_names(
    def: &DatasetDef,
    global_schemas: &Option<HashMap<String, HashMap<String, String>>>,
) -> Option<Vec<String>> {
    if let Some(ref names) = def.column_names {
        return Some(names.clone());
    }
    if let Some(ref inline) = def.schema_inline {
        return Some(inline.keys().cloned().collect());
    }
    if let Some(ref schema_name) = def.schema {
        if let Some(global) = global_schemas {
            if let Some(def_map) = global.get(schema_name) {
                return Some(def_map.keys().cloned().collect());
            }
        }
    }
    None
}

/// 按顺序重命名 DataFrame 列。列名多于实际列数时补 null 列。
pub(crate) fn apply_column_names_to_df(
    mut df: DataFrame,
    names: &[String],
) -> Result<DataFrame, PipelineError> {
    let old_names: Vec<String> = df
        .get_column_names()
        .iter()
        .map(|s| s.to_string())
        .collect();

    // 重命名已有列
    for (i, (old, new)) in old_names.iter().zip(names.iter()).enumerate() {
        if i < old_names.len() {
            df.rename(old, PlSmallStr::from(new.as_str()))?;
        }
    }

    // 列名多于实际列数：补全 null 列
    if names.len() > old_names.len() {
        let height = df.height();
        for name in &names[old_names.len()..] {
            let null_col = Column::new(PlSmallStr::from(name.as_str()), vec![""; height]);
            df.with_column(null_col).map_err(PipelineError::Polars)?;
        }
    }

    Ok(df)
}

// ══════════════════════════════════════════════════════════════
//  路径元数据提取
// ══════════════════════════════════════════════════════════════

/// 从文件路径提取元数据值。
/// - `_source_file`: 文件名（不含目录）
/// - `_source_path`: 完整路径
/// - 正则提取：第一个捕获组作为值
fn extract_path_values(path: &str, config: &PathColumnsConfig) -> Vec<(String, String)> {
    let mut values: Vec<(String, String)> = Vec::new();

    if config.add_source_file {
        let filename = std::path::Path::new(path)
            .file_name()
            .and_then(|s| s.to_str())
            .unwrap_or(path);
        values.push(("_source_file".into(), filename.to_string()));
    }

    if config.add_source_path {
        values.push(("_source_path".into(), path.to_string()));
    }

    if let Some(ref extracts) = config.extract {
        for ext in extracts {
            let group_idx = ext.group;
            match regex::Regex::new(&ext.regex) {
                Ok(re) => {
                    if let Some(caps) = re.captures(path) {
                        let value = caps
                            .get(group_idx)
                            .map(|m| m.as_str().to_string())
                            .unwrap_or_default();
                        values.push((ext.name.clone(), value));
                    } else {
                        values.push((ext.name.clone(), String::new()));
                    }
                }
                Err(_) => {
                    values.push((ext.name.clone(), String::new()));
                }
            }
        }
    }

    values
}

/// 向 Eager DataFrame 添加路径元数据列。
fn add_path_columns_to_df(
    mut df: DataFrame,
    path: &str,
    config: &PathColumnsConfig,
) -> Result<DataFrame, PipelineError> {
    let height = df.height();
    let pv = extract_path_values(path, config);
    for (name, value) in &pv {
        let col = Column::new(PlSmallStr::from(name.as_str()), vec![value.as_str(); height]);
        df.with_column(col).map_err(PipelineError::Polars)?;
    }
    Ok(df)
}

/// 向 LazyFrame 添加路径元数据列。
fn add_path_columns_to_lf(lf: LazyFrame, path: &str, config: &PathColumnsConfig) -> LazyFrame {
    let pv = extract_path_values(path, config);
    let mut result = lf;
    for (name, value) in &pv {
        let v = value.clone();
        result = result.with_column(lit(PlSmallStr::from(v)).alias(name.as_str()));
    }
    result
}

/// 解析 schema：优先使用内联，其次 schema_ref，再其次全局 schema。
pub fn resolve_schema(
    source_schema: &Option<HashMap<String, String>>,
    source_schema_ref: &Option<String>,
    global_schemas: &Option<HashMap<String, HashMap<String, String>>>,
) -> Result<Option<Arc<Schema>>, PipelineError> {
    if let Some(inline) = source_schema {
        let schema = types::schema_from_map(inline)?;
        return Ok(Some(Arc::new(schema)));
    }
    if let Some(ref_name) = source_schema_ref {
        if let Some(global) = global_schemas {
            if let Some(def) = global.get(ref_name) {
                let schema = types::schema_from_map(def)?;
                return Ok(Some(Arc::new(schema)));
            }
        }
        return Err(PipelineError::Config(format!(
            "引用的全局 schema '{}' 未定义",
            ref_name
        )));
    }
    Ok(None)
}

/// 从 DatasetDef 构建 Schema（内联 > schema_ref > 全局）。
pub(crate) fn build_schema(
    def: &DatasetDef,
    global_schemas: &Option<HashMap<String, HashMap<String, String>>>,
) -> Result<Option<Arc<Schema>>, PipelineError> {
    if let Some(ref inline) = def.schema_inline {
        Ok(Some(Arc::new(types::schema_from_map(inline)?)))
    } else if let Some(ref schema_name) = def.schema {
        if let Some(global) = global_schemas {
            if let Some(def_map) = global.get(schema_name) {
                Ok(Some(Arc::new(types::schema_from_map(def_map)?)))
            } else {
                Err(PipelineError::Config(format!(
                    "数据集引用的 schema '{}' 未定义",
                    schema_name
                )))
            }
        } else {
            Ok(None)
        }
    } else {
        Ok(None)
    }
}

// ══════════════════════════════════════════════════════════════
//  Glob 多文件读取
// ══════════════════════════════════════════════════════════════

use std::path::PathBuf;

/// 展开 glob 路径，返回排序后的文件列表。
pub(crate) fn expand_glob(pattern: &str) -> Result<Vec<PathBuf>, PipelineError> {
    let mut paths: Vec<PathBuf> = glob::glob(pattern)
        .map_err(|e| PipelineError::Config(format!("glob 模式 '{}' 无效: {}", pattern, e)))?
        .filter_map(|entry| entry.ok())
        .collect();

    if paths.is_empty() {
        return Err(PipelineError::Config(format!(
            "glob 模式 '{}' 未匹配到任何文件",
            pattern
        )));
    }
    paths.sort();
    Ok(paths)
}

/// 对齐多个 DataFrame 的列：取所有列名的并集，缺失列填 null。
pub(crate) fn align_dataframes(dfs: &mut Vec<DataFrame>) -> Result<(), PipelineError> {
    use std::collections::{HashMap, HashSet};

    // 1. 收集所有列名及其类型（保持首个 DataFrame 的列序优先）
    let mut all_cols: Vec<String> = Vec::new();
    let mut seen = HashSet::new();
    let mut col_types: HashMap<String, DataType> = HashMap::new();
    for df in dfs.iter() {
        for col in df.get_columns() {
            let s = col.name().to_string();
            if seen.insert(s.clone()) {
                all_cols.push(s.clone());
            }
            // 记录遇到的第一个非 Null 类型
            let dtype = col.dtype();
            if !matches!(dtype, DataType::Null) {
                col_types.entry(s).or_insert_with(|| dtype.clone());
            }
        }
    }

    // 2. 对每个 DataFrame，补全缺失的列
    for df in dfs.iter_mut() {
        let height = df.height();
        for col_name in &all_cols {
            let ps = PlSmallStr::from(col_name.as_str());
            if df.column(&ps).is_ok() {
                continue;
            }
            let dtype = col_types
                .get(col_name)
                .cloned()
                .unwrap_or(DataType::String);
            let null_col = Column::full_null(ps, height, &dtype);
            let mut tmp = df.clone();
            tmp.with_column(null_col)
                .map_err(PipelineError::Polars)?;
            *df = tmp;
        }
        // 3. 按统一顺序重排列
        let select_exprs: Vec<Expr> = all_cols
            .iter()
            .map(|c| col(PlSmallStr::from(c.as_str())))
            .collect();
        *df = df
            .clone()
            .lazy()
            .select(&select_exprs)
            .collect()
            .map_err(PipelineError::Polars)?;
    }

    Ok(())
}

/// 读取多个 CSV 合并为单个 DataFrame（eager 模式）。
fn read_csv_glob_eager(
    paths: &[PathBuf],
    has_header: bool,
    sep: u8,
    align_columns: bool,
    schema: Option<Arc<Schema>>,
    cfg: &RuntimeConfig,
    path_columns: Option<&PathColumnsConfig>,
) -> Result<DataFrame, PipelineError> {
    let mut dfs: Vec<DataFrame> = Vec::new();
    for path in paths {
        let path_str = path.to_string_lossy().to_string();
        let df = read_csv_eager(&path_str, has_header, sep, schema.clone(), cfg)?;
        let df = if let Some(pc) = path_columns {
            add_path_columns_to_df(df, &path_str, pc)?
        } else {
            df
        };
        dfs.push(df);
    }

    if align_columns && dfs.len() > 1 {
        align_dataframes(&mut dfs)?;
    }

    let mut result = dfs.remove(0);
    for df in dfs {
        result
            .vstack_mut(&df)
            .map_err(PipelineError::Polars)?;
    }
    Ok(result)
}

/// 读取多个 CSV 合并为单个 LazyFrame（lazy 模式）。
fn read_csv_glob_lazy(
    paths: &[PathBuf],
    has_header: bool,
    sep: u8,
    align_columns: bool,
    schema: Option<Arc<Schema>>,
    cfg: &RuntimeConfig,
    path_columns: Option<&PathColumnsConfig>,
) -> Result<LazyFrame, PipelineError> {
    if align_columns && paths.len() > 1 {
        // 列对齐模式：eager 读取所有文件，对齐后转 lazy
        let df = read_csv_glob_eager(paths, has_header, sep, true, schema, cfg, path_columns)?;
        return Ok(df.lazy());
    }

    // 非对齐模式：假设所有文件 schema 一致，直接用 concat
    let mut lfs: Vec<LazyFrame> = Vec::new();
    for path in paths {
        let path_str = path.to_string_lossy().to_string();
        let lf = read_csv_lazy(&path_str, has_header, sep, schema.clone(), cfg)?;
        let lf = if let Some(pc) = path_columns {
            add_path_columns_to_lf(lf, &path_str, pc)
        } else {
            lf
        };
        lfs.push(lf);
    }

    let args = UnionArgs {
        parallel: true,
        ..Default::default()
    };
    concat(&lfs, args).map_err(PipelineError::Polars)
}

/// 从 DatasetDef 读取。
pub fn read_dataset(
    def: &DatasetDef,
    global_schemas: &Option<HashMap<String, HashMap<String, String>>>,
    mode: ExecutionMode,
    cfg: &RuntimeConfig,
) -> Result<Dataset, PipelineError> {
    // 压缩/归档：先解压到临时目录，再 glob 读取所有 CSV
    if let Some(ref comp) = def.compression {
        let tmp_dir = std::env::temp_dir().join(format!("elephant_decompress_{}", std::process::id()));

        // 支持通配符：glob 展开所有匹配的压缩文件
        let archive_paths: Vec<PathBuf> = if def.glob || def.path.contains('*') || def.path.contains('?') {
            expand_glob(&def.path)?
        } else {
            vec![PathBuf::from(&def.path)]
        };

        let mut all_csv_files = Vec::new();
        for archive_path in &archive_paths {
            if archive_paths.len() > 1 {
                eprintln!("    解压: {} ({})", archive_path.display(), comp);
            }
            let files = elephant_storage::decompress::decompress_archive(archive_path, &tmp_dir, comp)?;
            all_csv_files.extend(files);
        }
        eprintln!("    解压出 {} 个 CSV 文件 (来自 {} 个压缩文件)", all_csv_files.len(), archive_paths.len());

        let sep = def.separator.as_bytes().first().copied().unwrap_or(b',');
        let schema = build_schema(def, global_schemas)?;
        let pc = def.path_columns.as_ref();
        let result = match mode {
            ExecutionMode::Eager => {
                let df = read_csv_glob_eager(&all_csv_files, def.has_header, sep, true, schema, cfg, pc)?;
                Ok(Dataset::Eager(df))
            }
            _ => {
                let lf = read_csv_glob_lazy(&all_csv_files, def.has_header, sep, true, schema, cfg, pc)?;
                Ok(Dataset::Lazy(lf))
            }
        };
        // 清理临时目录
        let _ = std::fs::remove_dir_all(&tmp_dir);
        return result;
    }

    let sep = def.separator.as_bytes().first().copied().unwrap_or(b',');
    let pc = def.path_columns.as_ref();

    let schema = if let Some(ref inline) = def.schema_inline {
        Some(Arc::new(types::schema_from_map(inline)?))
    } else if let Some(ref schema_name) = def.schema {
        if let Some(global) = global_schemas {
            if let Some(def_map) = global.get(schema_name) {
                Some(Arc::new(types::schema_from_map(def_map)?))
            } else {
                return Err(PipelineError::Config(format!(
                    "数据集 '{}' 引用的 schema '{}' 未定义",
                    def.path, schema_name
                )));
            }
        } else {
            None
        }
    } else {
        None
    };

    if def.glob {
        let paths = expand_glob(&def.path)?;
        eprintln!("    glob: 匹配到 {} 个文件", paths.len());
        match mode {
            ExecutionMode::Eager => {
                let df = read_csv_glob_eager(&paths, def.has_header, sep, def.align_columns, schema, cfg, pc)?;
                Ok(Dataset::Eager(df))
            }
            _ => {
                let lf = read_csv_glob_lazy(&paths, def.has_header, sep, def.align_columns, schema, cfg, pc)?;
                Ok(Dataset::Lazy(lf))
            }
        }
    } else {
        match mode {
            ExecutionMode::Eager => {
                let df = read_csv_eager(&def.path, def.has_header, sep, schema, cfg)?;
                // 无表头时应用列名
                let df = if !def.has_header {
                    if let Some(ref names) = get_effective_column_names(def, global_schemas) {
                        apply_column_names_to_df(df, names)?
                    } else {
                        df
                    }
                } else {
                    df
                };
                let df = if let Some(pc) = pc {
                    add_path_columns_to_df(df, &def.path, pc)?
                } else {
                    df
                };
                Ok(Dataset::Eager(df))
            }
            _ => {
                let lf = read_csv_lazy(&def.path, def.has_header, sep, schema, cfg)?;
                // 无表头时应用列名
                let lf = if !def.has_header {
                    if let Some(ref names) = get_effective_column_names(def, global_schemas) {
                        let exprs: Vec<Expr> = (0..names.len())
                            .map(|i| {
                                let old = format!("column_{}", i + 1);
                                col(old.as_str()).alias(names[i].as_str())
                            })
                            .collect();
                        lf.select(&exprs)
                    } else {
                        lf
                    }
                } else {
                    lf
                };
                let lf = if let Some(pc) = pc {
                    add_path_columns_to_lf(lf, &def.path, pc)
                } else {
                    lf
                };
                Ok(Dataset::Lazy(lf))
            }
        }
    }
}

/// 获取系统总内存（字节）。Linux 从 /proc/meminfo 读取，非 Linux 返回 None。
fn get_total_memory_bytes() -> Option<u64> {
    let content = std::fs::read_to_string("/proc/meminfo").ok()?;
    for line in content.lines() {
        if line.starts_with("MemTotal:") {
            let kb: u64 = line.split_whitespace().nth(1)?.parse().ok()?;
            return Some(kb * 1024);
        }
    }
    None
}

/// 检查文件大小，超过系统内存 50% 时输出警告。
fn check_file_size_warning(path: &str) {
    let file_size = std::fs::metadata(path).ok().map(|m| m.len());
    let (Some(total_mem), Some(size)) = (get_total_memory_bytes(), file_size) else {
        return;
    };
    if size > total_mem / 2 {
        let size_gb = size as f64 / (1024.0 * 1024.0 * 1024.0);
        let mem_gb = total_mem as f64 / (1024.0 * 1024.0 * 1024.0);
        eprintln!(
            "  ⚠ 内存警告: 文件 {} 大小 {:.1} GB，超过系统内存 {:.1} GB 的 50%",
            path, size_gb, mem_gb
        );
        eprintln!("    建议使用 streaming 模式避免 OOM: execution.mode: streaming");
    }
}

/// 执行 read 操作步骤。
pub fn execute(step: &Step, ctx: &mut Context) -> Result<(), PipelineError> {
    // 如果指定了 dataset 引用，使用预声明数据集定义读取
    if let Some(ref dataset_name) = step.dataset {
        if step.source.is_some() {
            return Err(PipelineError::Config(
                "read 操作中 dataset 与 source 不能同时指定".into(),
            ));
        }
        let def = ctx.get_dataset_def(dataset_name)?;
        check_file_size_warning(&def.path);
        let schemas = ctx.global_schemas().clone();
        let ds = read_dataset(def, &schemas, ctx.mode, ctx.runtime_config())?;
        let alias = step
            .alias
            .clone()
            .unwrap_or_else(|| format!("read_{}", def.path));
        eprintln!("    从数据集 '{}' 读取: {}", dataset_name, def.path);
        ctx.store(alias, ds);
        return Ok(());
    }

    let source = step
        .source
        .as_ref()
        .ok_or_else(|| PipelineError::MissingField("read 操作缺少 source 字段".into()))?;

    // 压缩/归档：先解压到临时目录，再 glob 读取所有 CSV
    if let Some(ref comp) = source.compression {
        if source.remote.is_some() {
            return Err(PipelineError::Config(
                "压缩解压暂不支持远程文件".into(),
            ));
        }
        let tmp_dir = std::env::temp_dir().join(format!("elephant_decompress_{}", std::process::id()));

        // 支持通配符：glob 展开所有匹配的压缩文件
        let archive_paths: Vec<PathBuf> = if source.glob || source.path.contains('*') || source.path.contains('?') {
            expand_glob(&source.path)?
        } else {
            vec![PathBuf::from(&source.path)]
        };

        let mut all_csv_files = Vec::new();
        for archive_path in &archive_paths {
            if archive_paths.len() > 1 {
                eprintln!("    解压: {} ({})", archive_path.display(), comp);
            }
            let files = elephant_storage::decompress::decompress_archive(archive_path, &tmp_dir, comp)?;
            all_csv_files.extend(files);
        }
        eprintln!("    解压出 {} 个 CSV 文件 (来自 {} 个压缩文件)", all_csv_files.len(), archive_paths.len());

        let sep = source.separator.as_bytes().first().copied().unwrap_or(b',');
        let schema = resolve_schema(&source.schema, &source.schema_ref, &None)?;
        let cfg = ctx.runtime_config();
        let pc = source.path_columns.as_ref();
        let alias = step.alias.clone().unwrap_or_else(|| format!("read_{}", source.path));

        match ctx.mode {
            ExecutionMode::Eager => {
                let df = read_csv_glob_eager(&all_csv_files, source.has_header, sep, true, schema, cfg, pc)?;
                eprintln!("    读取 {} 行，{} 列", df.height(), df.width());
                ctx.store(alias, Dataset::Eager(df));
            }
            _ => {
                let lf = read_csv_glob_lazy(&all_csv_files, source.has_header, sep, true, schema, cfg, pc)?;
                ctx.store(alias, Dataset::Lazy(lf));
            }
        }
        let _ = std::fs::remove_dir_all(&tmp_dir);
        return Ok(());
    }

    // Glob 多文件读取
    if source.glob {
        if source.remote.is_some() {
            return Err(PipelineError::Config(
                "glob 模式暂不支持远程文件读取".into(),
            ));
        }
        let paths = expand_glob(&source.path)?;
        eprintln!("    glob: 匹配到 {} 个文件", paths.len());

        let sep = source
            .separator
            .as_bytes()
            .first()
            .copied()
            .unwrap_or(b',');
        let schema = resolve_schema(&source.schema, &source.schema_ref, &None)?;
        let cfg = ctx.runtime_config();
        let pc = source.path_columns.as_ref();
        let alias = step
            .alias
            .clone()
            .unwrap_or_else(|| format!("read_{}", source.path));

        match ctx.mode {
            ExecutionMode::Eager => {
                let df = read_csv_glob_eager(&paths, source.has_header, sep, source.align_columns, schema, cfg, pc)?;
                eprintln!("    读取 {} 行，{} 列", df.height(), df.width());
                ctx.store(alias, Dataset::Eager(df));
            }
            _ => {
                let lf = read_csv_glob_lazy(&paths, source.has_header, sep, source.align_columns, schema, cfg, pc)?;
                ctx.store(alias, Dataset::Lazy(lf));
            }
        }
        return Ok(());
    }

    // MySQL 读取
    if source.source_type == "mysql" {
        let remote_name = source.remote.as_deref().ok_or_else(|| {
            PipelineError::MissingField("MySQL 读取需要 remote 字段".into())
        })?;
        let query = if let Some(ref q) = source.query {
            q.clone()
        } else if source.path.to_lowercase().starts_with("select") {
            source.path.clone()
        } else {
            format!("SELECT * FROM {}", source.path)
        };
        let (columns, rows) = elephant_storage::remote_io::query_mysql(remote_name, &query)
            .map_err(|e| PipelineError::Operation(e))?;
        let df = vec_to_dataframe(&columns, &rows)?;
        let alias = step.alias.clone().unwrap_or_else(|| format!("read_mysql_{}", remote_name));
        eprintln!("    读取 {} 行，{} 列", df.height(), df.width());
        ctx.store(alias, Dataset::Eager(df));
        return Ok(());
    }

    // 支持远程读取：下载到临时文件
    let (actual_path, tmp_file) = if let Some(ref remote_name) = source.remote {
        let remote_path = source
            .remote_path
            .as_deref()
            .unwrap_or(&source.path);
        let tmp = std::env::temp_dir().join(format!("elephant_dl_{}", std::process::id()));
        elephant_storage::remote_io::download(remote_name, remote_path, &tmp)
            .map_err(|e| PipelineError::Operation(e))?;
        (tmp.to_string_lossy().to_string(), Some(tmp))
    } else {
        (source.path.clone(), None)
    };

    check_file_size_warning(&actual_path);

    let sep = source
        .separator
        .as_bytes()
        .first()
        .copied()
        .unwrap_or(b',');

    let schema = resolve_schema(&source.schema, &source.schema_ref, &None)?;

    let cfg = ctx.runtime_config();
    let pc = source.path_columns.as_ref();

    let result = match ctx.mode {
        ExecutionMode::Eager => {
            let mut df = read_csv_eager(&actual_path, source.has_header, sep, schema, cfg)?;
            if let Some(ref names) = source.column_names {
                let old_names: Vec<String> = df.get_column_names().iter().map(|s| s.to_string()).collect();
                for (old, new) in old_names.iter().zip(names.iter()) {
                    df.rename(old, PlSmallStr::from(new.as_str()))?;
                }
            }
            // 注入路径元数据列
            if let Some(pc) = pc {
                df = add_path_columns_to_df(df, &actual_path, pc)?;
            }
            let alias = step
                .alias
                .clone()
                .unwrap_or_else(|| format!("read_{}", source.path));
            eprintln!("    读取 {} 行，{} 列", df.height(), df.width());
            ctx.store(alias, Dataset::Eager(df));
            Ok(())
        }
        _ => {
            let mut lf = read_csv_lazy(&actual_path, source.has_header, sep, schema, cfg)?;
            lf = if let Some(ref names) = source.column_names {
                let exprs: Vec<Expr> = (0..names.len())
                    .map(|i| {
                        let old = format!("column_{}", i + 1);
                        col(old.as_str()).alias(names[i].as_str())
                    })
                    .collect();
                lf.select(&exprs)
            } else {
                lf
            };
            // 注入路径元数据列
            if let Some(pc) = pc {
                lf = add_path_columns_to_lf(lf, &actual_path, pc);
            }
            let alias = step
                .alias
                .clone()
                .unwrap_or_else(|| format!("read_{}", source.path));
            ctx.store(alias, Dataset::Lazy(lf));
            Ok(())
        }
    };

    // 清理临时下载文件
    if let Some(tmp) = tmp_file {
        let _ = std::fs::remove_file(&tmp);
    }

    result
}

/// 将 MySQL 查询结果转为 Polars DataFrame。
fn vec_to_dataframe(columns: &[String], rows: &[Vec<String>]) -> Result<DataFrame, PipelineError> {
    use polars::prelude::*;
    if rows.is_empty() {
        let empty_cols: Vec<Column> = columns.iter()
            .map(|c| Column::new(PlSmallStr::from(c.as_str()), Vec::<String>::new()))
            .collect();
        return DataFrame::new(empty_cols).map_err(PipelineError::Polars);
    }
    let mut cols: Vec<Column> = Vec::new();
    for (i, name) in columns.iter().enumerate() {
        let vals: Vec<&str> = rows.iter().map(|r| r[i].as_str()).collect();
        cols.push(Column::new(PlSmallStr::from(name.as_str()), vals));
    }
    DataFrame::new(cols).map_err(PipelineError::Polars)
}
