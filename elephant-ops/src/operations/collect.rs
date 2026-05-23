//! collect 操作：跨目录收集文件，按文件名匹配合并。
//!
//! 遍历每个预声明的目录数据集，展开 glob / 解压，
//! 为每个文件添加 _source_file 列，全部 union 为一个 Dataset。
//! 后续可用 dedup 去重、group_apply 按 _source_file 分文件输出。

use polars::prelude::*;
use std::path::PathBuf;

use elephant_interface::config::Step;
use elephant_context::context::{Context, Dataset, ExecutionMode};
use elephant_interface::error::PipelineError;
use crate::operations::read;

/// 展开目录数据集，返回所有 CSV 文件路径列表。
fn expand_directory(
    dir_dataset_name: &str,
    ctx: &Context,
) -> Result<(Vec<PathBuf>, bool, u8, String), PipelineError> {
    let def = ctx.get_dataset_def(dir_dataset_name)?;

    // 展开 glob
    let paths: Vec<PathBuf> = if def.glob || def.path.contains('*') || def.path.contains('?') {
        read::expand_glob(&def.path)?
    } else {
        vec![PathBuf::from(&def.path)]
    };

    let sep = def.separator.as_bytes().first().copied().unwrap_or(b',');

    // 如果有压缩，先解压
    if let Some(ref comp) = def.compression {
        let tmp_dir = std::env::temp_dir().join(format!("elephant_collect_{}", std::process::id()));
        let mut csv_files = Vec::new();
        for path in &paths {
            let files = elephant_storage::decompress::decompress_archive(path, &tmp_dir, comp)?;
            csv_files.extend(files);
        }
        return Ok((csv_files, def.has_header, sep, tmp_dir.to_string_lossy().to_string()));
    }

    Ok((paths, def.has_header, sep, String::new()))
}

/// 执行 collect 操作步骤。
pub fn execute(step: &Step, ctx: &mut Context) -> Result<(), PipelineError> {
    let directories = step
        .directories
        .as_ref()
        .ok_or_else(|| PipelineError::MissingField("collect 操作缺少 directories 字段".into()))?;

    if directories.is_empty() {
        return Err(PipelineError::Config("collect 操作 directories 不能为空".into()));
    }

    let add_source = step.add_source_column;
    let cfg = ctx.runtime_config();
    let mut all_dfs: Vec<DataFrame> = Vec::new();
    let mut total_files = 0usize;
    let mut tmp_dirs: Vec<String> = Vec::new();

    for dir_name in directories {
        let (csv_files, has_header, sep, tmp_dir) = expand_directory(dir_name, ctx)?;
        if !tmp_dir.is_empty() {
            tmp_dirs.push(tmp_dir);
        }

        for csv_path in &csv_files {
            let filename = csv_path
                .file_name()
                .and_then(|s| s.to_str())
                .unwrap_or("unknown")
                .to_string();

            let def = ctx.get_dataset_def(dir_name)?;
            let schemas = ctx.global_schemas().clone();
            let schema = read::build_schema(def, &schemas)?;

            // eager 读取（为列对齐做准备）
            let mut df = read::read_csv_eager(
                &csv_path.to_string_lossy(),
                has_header,
                sep,
                schema,
                cfg,
            )?;

            // 无表头时应用列名
            if !has_header {
                let schemas = ctx.global_schemas().clone();
                if let Some(ref names) = read::get_effective_column_names(def, &schemas) {
                    df = read::apply_column_names_to_df(df, names)?;
                }
            }

            // 添加 _source_file 列
            if add_source {
                let source_col = Column::new(
                    PlSmallStr::from("_source_file"),
                    vec![filename.as_str(); df.height()],
                );
                df.with_column(source_col)
                    .map_err(PipelineError::Polars)?;
            }

            all_dfs.push(df);
            total_files += 1;
        }
    }

    if all_dfs.is_empty() {
        return Err(PipelineError::Config("collect 操作未找到任何 CSV 文件".into()));
    }

    eprintln!(
        "    collect: {} 个目录 -> {} 个文件",
        directories.len(),
        total_files
    );

    // 列对齐（处理不同文件列不一致的情况）
    if all_dfs.len() > 1 {
        read::align_dataframes(&mut all_dfs)?;
    }

    // 合并所有 DataFrame
    let mut result = all_dfs.remove(0);
    for df in all_dfs {
        result
            .vstack_mut(&df)
            .map_err(PipelineError::Polars)?;
    }

    eprintln!("    collect 合并后: {} 行, {} 列", result.height(), result.width());

    let alias = step
        .alias
        .clone()
        .unwrap_or_else(|| "collected".into());

    match ctx.mode {
        ExecutionMode::Eager => {
            ctx.store(alias, Dataset::Eager(result));
        }
        _ => {
            ctx.store(alias, Dataset::Lazy(result.lazy()));
        }
    }

    // 清理临时目录
    for dir in &tmp_dirs {
        let _ = std::fs::remove_dir_all(dir);
    }

    Ok(())
}
