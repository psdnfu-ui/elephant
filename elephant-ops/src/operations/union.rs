//! union 操作：纵向合并多个数据集（输入别名自动去重）。

use std::collections::HashSet;
use polars::prelude::*;

use elephant_interface::config::{SourceOrRef, Step};
use elephant_context::context::{Context, Dataset, ExecutionMode};
use elephant_interface::error::PipelineError;
use crate::operations::read;

/// 执行 union 操作步骤。
///
/// 从 `input`、`inputs`、`with` 三个来源收集输入数据集，
/// 按别名去重后纵向合并。同一别名只参与一次合并。
pub fn execute(step: &Step, ctx: &mut Context) -> Result<(), PipelineError> {
    // 收集所有需要 union 的输入别名（按别名去重）
    let mut input_names: HashSet<&str> = HashSet::new();

    // 从 input 字段收集
    if let Some(ref name) = step.input {
        input_names.insert(name.as_str());
    }

    // 从 inputs 列表收集
    if let Some(ref names) = step.inputs {
        for name in names {
            input_names.insert(name.as_str());
        }
    }

    // 从 with 字段收集（仅 Ref / TaskRef 有别名，Source 直接读文件）
    let mut with_source_lf: Option<LazyFrame> = None;
    if let Some(with_ref) = &step.with {
        match with_ref {
            SourceOrRef::Ref { dataset } => {
                input_names.insert(dataset.as_str());
            }
            SourceOrRef::TaskRef { task_output } => {
                input_names.insert(task_output.as_str());
            }
            SourceOrRef::Source(src) => {
                let sep = src
                    .separator
                    .as_bytes()
                    .first()
                    .copied()
                    .unwrap_or(b',');
                let schema = read::resolve_schema(&src.schema, &src.schema_ref, &None)?;
                let cfg = ctx.runtime_config();
                with_source_lf = Some(
                    LazyCsvReader::new(&src.path)
                        .with_has_header(src.has_header)
                        .with_separator(sep)
                        .with_chunk_size(cfg.read_chunk_size)
                        .with_schema(schema)
                        .finish()?,
                );
            }
        }
    }

    // 获取去重后的所有 LazyFrame
    let mut all_lfs: Vec<LazyFrame> = Vec::new();

    if !input_names.is_empty() {
        for name in &input_names {
            let ds = ctx.get(name)?;
            all_lfs.push(ds.to_lazy());
        }
    } else {
        // 兼容：input 为 None 且 inputs 为空时，取上一步输出
        let base_input = ctx.resolve_input(None)?;
        all_lfs.push(base_input.to_lazy());
    }

    // 追加 with 中的直接文件源
    if let Some(lf) = with_source_lf {
        all_lfs.push(lf);
    }

    if all_lfs.is_empty() {
        return Err(PipelineError::MissingField(
            "union 操作需要 inputs 或 with 字段".into(),
        ));
    }

    let combined = concat(
        &all_lfs,
        UnionArgs {
            parallel: true,
            rechunk: true,
            to_supertypes: true,
            ..Default::default()
        },
    )?;

    match ctx.mode {
        ExecutionMode::Eager => {
            let result = combined.collect()?;
            let alias = step.alias.clone().unwrap_or_else(|| "combined".into());
            eprintln!("    合并后: {} 行", result.height());
            ctx.store(alias, Dataset::Eager(result));
        }
        _ => {
            let alias = step.alias.clone().unwrap_or_else(|| "combined".into());
            ctx.store(alias, Dataset::Lazy(combined));
        }
    }

    Ok(())
}
