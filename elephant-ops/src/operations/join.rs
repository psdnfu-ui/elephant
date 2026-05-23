//! join 操作：表连接（left / inner / outer / cross）。

use polars::prelude::*;

use elephant_interface::config::{SourceOrRef, Step};
use elephant_context::context::{Context, Dataset, ExecutionMode};
use elephant_interface::error::PipelineError;
use crate::operations::read;

/// 解析连接类型。
fn parse_join_type(how: &str) -> Result<JoinType, PipelineError> {
    match how {
        "left" => Ok(JoinType::Left),
        "inner" => Ok(JoinType::Inner),
        "outer" | "full" => Ok(JoinType::Full),
        "cross" => Ok(JoinType::Cross),
        other => Err(PipelineError::UnsupportedOperation(format!(
            "不支持的连接类型: '{}'",
            other
        ))),
    }
}

/// 执行 join 操作步骤。
pub fn execute(step: &Step, ctx: &mut Context) -> Result<(), PipelineError> {
    let left_input = step.left.as_deref();
    let right_ref = step
        .right
        .as_ref()
        .ok_or_else(|| PipelineError::MissingField("join 操作缺少 right 字段".into()))?;

    let how = step.how.as_deref().unwrap_or("left");
    let join_type = parse_join_type(how)?;

    let suffix = step.suffix.clone().unwrap_or_else(|| "_right".into());

    // 解析左表
    let left_ds = ctx.resolve_input(left_input)?;

    // 解析右表
    let right_lf = match right_ref {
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
            // task_output 格式: "task_name:dataset_name" 或直接 "dataset_name"
            let ds = ctx.get(&task_output)?;
            ds.to_lazy()
        }
    };

    // 解析连接键
    let (left_on, right_on): (Vec<Expr>, Vec<Expr>);

    if let Some(on_cols) = &step.on {
        left_on = on_cols.iter().map(|c| col(c.as_str())).collect();
        right_on = on_cols.iter().map(|c| col(c.as_str())).collect();
    } else if let (Some(left_cols), Some(right_cols)) = (&step.left_on, &step.right_on) {
        left_on = left_cols.iter().map(|c| col(c.as_str())).collect();
        right_on = right_cols.iter().map(|c| col(c.as_str())).collect();
    } else {
        return Err(PipelineError::MissingField(
            "join 操作需要 on 或 (left_on + right_on) 字段".into(),
        ));
    }

    let left_lf = left_ds.to_lazy();

    let joined = left_lf.join_builder()
        .with(right_lf)
        .left_on(left_on)
        .right_on(right_on)
        .how(join_type)
        .suffix(suffix)
        .finish();

    match ctx.mode {
        ExecutionMode::Eager => {
            let result = joined.collect()?;
            let alias = step.alias.clone().unwrap_or_else(|| "joined".into());
            eprintln!("    连接后: {} 行，{} 列", result.height(), result.width());
            ctx.store(alias, Dataset::Eager(result));
        }
        _ => {
            let alias = step.alias.clone().unwrap_or_else(|| "joined".into());
            ctx.store(alias, Dataset::Lazy(joined));
        }
    }

    Ok(())
}
