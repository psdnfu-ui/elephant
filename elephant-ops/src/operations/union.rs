//! union 操作：纵向合并多个数据集。

use polars::prelude::*;

use elephant_interface::config::{SourceOrRef, Step};
use elephant_context::context::{Context, Dataset, ExecutionMode};
use elephant_interface::error::PipelineError;
use crate::operations::read;

/// 执行 union 操作步骤。
pub fn execute(step: &Step, ctx: &mut Context) -> Result<(), PipelineError> {
    // 获取基础输入
    let base_input = ctx.resolve_input(step.input.as_deref())?;

    let base_lf = base_input.to_lazy();

    // 收集所有需要 union 的数据源
    let mut to_union: Vec<LazyFrame> = Vec::new();

    // 从 inputs 列表获取
    if let Some(input_names) = &step.inputs {
        for name in input_names {
            let ds = ctx.get(name)?;
            to_union.push(ds.to_lazy());
        }
    }

    // 从 with 字段获取
    if let Some(with_ref) = &step.with {
        let lf = match with_ref {
            SourceOrRef::Source(src) => {
                let sep = src
                    .separator
                    .as_bytes()
                    .first()
                    .copied()
                    .unwrap_or(b',');
                let schema = read::resolve_schema(&src.schema, &src.schema_ref, &None)?;
                let cfg = ctx.runtime_config();
                LazyCsvReader::new(&src.path)
                    .with_has_header(src.has_header)
                    .with_separator(sep)
                    .with_chunk_size(cfg.read_chunk_size)
                    .with_schema(schema)
                    .finish()?
            }
            SourceOrRef::Ref { dataset } => {
                let ds = ctx.get(dataset)?;
                ds.to_lazy()
            }
            SourceOrRef::TaskRef { task_output } => {
                let ds = ctx.get(&task_output)?;
                ds.to_lazy()
            }
        };
        to_union.push(lf);
    }

    if to_union.is_empty() {
        return Err(PipelineError::MissingField(
            "union 操作需要 inputs 或 with 字段".into(),
        ));
    }

    let mut all_lfs = vec![base_lf];
    all_lfs.extend(to_union);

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
