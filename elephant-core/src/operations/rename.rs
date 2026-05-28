//! rename 操作：重命名列。


use elephant_interface::config::Step;
use crate::context::{ExecutionContext, Dataset};
use elephant_interface::error::PipelineError;

/// 执行 rename 操作步骤。
pub fn execute(step: &Step, ctx: &mut dyn ExecutionContext) -> Result<(), PipelineError> {
    let rename_map = step
        .rename_map
        .as_ref()
        .ok_or_else(|| PipelineError::MissingField(
            "rename 操作缺少 rename_map 字段".into(),
        ))?;

    if rename_map.is_empty() {
        return Err(PipelineError::Config("rename_map 不能为空".into()));
    }

    let input = ctx.resolve_input(step.input.as_deref())?;
    let alias = step.alias.clone().unwrap_or_else(|| "renamed".into());

    match input {
        Dataset::Eager(df) => {
            let mut result = df.clone();
            for (old, new) in rename_map {
                result.rename(old.as_str(), polars::prelude::PlSmallStr::from(new.as_str()))?;
            }
            eprintln!("    rename: {} 列", rename_map.len());
            ctx.store(alias, Dataset::Eager(result));
        }
        Dataset::Lazy(lf) => {
            // limit(0) 获取 schema 不取数据，避免全量 collect OOM
            let df = lf.clone().limit(0).collect()?;
            let fields = df.fields();
            let exprs: Vec<polars::prelude::Expr> = fields
                .iter()
                .map(|f| {
                    let name = f.name().to_string();
                    let new_name = rename_map.get(&name).unwrap_or(&name);
                    polars::prelude::col(name.as_str()).alias(new_name.as_str())
                })
                .collect();
            let result = lf.clone().select(&exprs);
            eprintln!("    rename: {} 列", rename_map.len());
            ctx.store(alias, Dataset::Lazy(result));
        }
    }

    Ok(())
}
