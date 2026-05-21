//! read 操作：从 CSV 文件读取数据，支持 schema 类型指定。
//!
//! 大文件优化：根据 RuntimeConfig 设置 chunk_size、low_memory 等参数。

use polars::prelude::*;
use std::collections::HashMap;
use std::sync::Arc;

use crate::config::{DatasetDef, Step};
use crate::context::{Context, Dataset, ExecutionMode, RuntimeConfig};
use crate::error::PipelineError;
use crate::types;

/// 读取 CSV 为 DataFrame，应用 schema。
fn read_csv_eager(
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
fn read_csv_lazy(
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

/// 从 DatasetDef 读取。
pub fn read_dataset(
    def: &DatasetDef,
    global_schemas: &Option<HashMap<String, HashMap<String, String>>>,
    mode: ExecutionMode,
    cfg: &RuntimeConfig,
) -> Result<Dataset, PipelineError> {
    let sep = def.separator.as_bytes().first().copied().unwrap_or(b',');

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

    match mode {
        ExecutionMode::Eager => {
            let df = read_csv_eager(&def.path, def.has_header, sep, schema, cfg)?;
            Ok(Dataset::Eager(df))
        }
        _ => {
            let lf = read_csv_lazy(&def.path, def.has_header, sep, schema, cfg)?;
            Ok(Dataset::Lazy(lf))
        }
    }
}

/// 执行 read 操作步骤。
pub fn execute(step: &Step, ctx: &mut Context) -> Result<(), PipelineError> {
    let source = step
        .source
        .as_ref()
        .ok_or_else(|| PipelineError::MissingField("read 操作缺少 source 字段".into()))?;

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
        let (columns, rows) = crate::remote_io::query_mysql(remote_name, &query)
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
        crate::remote_io::download(remote_name, remote_path, &tmp)
            .map_err(|e| PipelineError::Operation(e))?;
        (tmp.to_string_lossy().to_string(), Some(tmp))
    } else {
        (source.path.clone(), None)
    };

    let sep = source
        .separator
        .as_bytes()
        .first()
        .copied()
        .unwrap_or(b',');

    let schema = resolve_schema(&source.schema, &source.schema_ref, &None)?;

    let cfg = ctx.runtime_config();

    let result = match ctx.mode {
        ExecutionMode::Eager => {
            let mut df = read_csv_eager(&actual_path, source.has_header, sep, schema, cfg)?;
            if let Some(ref names) = source.column_names {
                let old_names: Vec<String> = df.get_column_names().iter().map(|s| s.to_string()).collect();
                for (old, new) in old_names.iter().zip(names.iter()) {
                    df.rename(old, PlSmallStr::from(new.as_str()))?;
                }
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
            let lf = read_csv_lazy(&actual_path, source.has_header, sep, schema, cfg)?;
            let lf = if let Some(ref names) = source.column_names {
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
