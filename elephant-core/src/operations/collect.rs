//! collect 操作：跨目录收集文件，按文件名匹配合并（v0.16.0: streaming）。
//!
//! 遍历每个预声明的目录数据集，展开 glob / 解压，
//! 使用 LazyFrame + concat 流式合并，避免全量 eager collect OOM。

use polars::prelude::*;
use std::path::PathBuf;

use elephant_interface::config::Step;
use crate::context::{Context, Dataset};
use elephant_interface::error::PipelineError;
use crate::operations::read;

/// 展开目录数据集，返回所有 CSV 文件路径列表。
fn expand_directory(
    dir_dataset_name: &str,
    ctx: &Context,
) -> Result<(Vec<PathBuf>, bool, u8, String), PipelineError> {
    let def = ctx.get_dataset_def(dir_dataset_name)?;
    let paths: Vec<PathBuf> = if def.glob || def.path.contains('*') || def.path.contains('?') {
        read::expand_glob(&def.path)?
    } else {
        vec![PathBuf::from(&def.path)]
    };
    let sep = def.separator.as_bytes().first().copied().unwrap_or(b',');
    if let Some(comp) = def.compression.as_deref() {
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

/// 执行 collect 操作步骤（v0.16.0: streaming LazyFrame concat）。
pub fn execute(step: &Step, ctx: &mut Context) -> Result<(), PipelineError> {
    let directories = step.directories.as_ref()
        .ok_or_else(|| PipelineError::MissingField("collect 操作缺少 directories 字段".into()))?;
    if directories.is_empty() {
        return Err(PipelineError::Config("collect 操作 directories 不能为空".into()));
    }

    let add_source = step.add_source_column;
    let cfg = ctx.runtime_config();
    let mut all_lfs: Vec<LazyFrame> = Vec::new();
    let mut total_files = 0usize;
    let mut tmp_dirs: Vec<String> = Vec::new();

    for dir_name in directories {
        let (csv_files, has_header, sep, tmp_dir) = expand_directory(dir_name, ctx)?;
        if !tmp_dir.is_empty() { tmp_dirs.push(tmp_dir); }

        for csv_path in &csv_files {
            let filename = csv_path.file_name().and_then(|s| s.to_str()).unwrap_or("unknown").to_string();
            let def = ctx.get_dataset_def(dir_name)?;
            let schemas = ctx.global_schemas().clone();
            let schema = read::build_schema(def, &schemas)?;

            // Lazy read with schema
            let mut lf = read::read_csv_lazy(&csv_path.to_string_lossy(), has_header, sep, schema, cfg)?;

            // 无表头时用 select + alias 应用列名
            if !has_header {
                let schemas2 = ctx.global_schemas().clone();
                if let Some(ref names) = read::get_effective_column_names(def, &schemas2) {
                    // 重命名列：_c0 → name, _c1 → name, ...
                    let existing = lf.clone().collect()?.get_column_names().iter().map(|s| s.to_string()).collect::<Vec<_>>();
                    let exprs: Vec<Expr> = existing.iter().zip(names.iter())
                        .map(|(old, new)| col(old.as_str()).alias(new.as_str()))
                        .chain(names.iter().skip(existing.len()).map(|n| lit(NULL).alias(n.as_str())))
                        .collect();
                    lf = lf.select(&exprs);
                }
            }

            // 添加 _source_file 列
            if add_source {
                lf = lf.with_column(lit(PlSmallStr::from(filename.as_str())).alias("_source_file"));
            }

            all_lfs.push(lf);
            total_files += 1;
        }
    }

    if all_lfs.is_empty() {
        return Err(PipelineError::Config("collect 操作未找到任何 CSV 文件".into()));
    }

    eprintln!("    collect: {} 个目录 -> {} 个文件", directories.len(), total_files);

    // streaming concat（不 eager collect，内存可控）
    let combined = if all_lfs.len() == 1 {
        all_lfs.remove(0)
    } else {
        polars::prelude::concat(all_lfs, UnionArgs {
            parallel: true,
            rechunk: false,
            to_supertypes: true,
            ..Default::default()
        }).map_err(PipelineError::Polars)?
    };

    let alias = step.alias.clone().unwrap_or_else(|| "collected".into());
    ctx.store(alias, Dataset::Lazy(combined));

    // 清理临时目录
    for dir in &tmp_dirs { let _ = std::fs::remove_dir_all(dir); }
    Ok(())
}
