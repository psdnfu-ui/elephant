//! group_apply 操作：分组后对每个分组执行子 pipeline。
//!
//! 类似 Pandas 的 `groupby().apply()`：
//! 1. 按 `group_columns` 将输入 DataFrame 分区
//! 2. 对每个分区独立执行 `sub_pipeline` 中的操作步骤
//! 3. 合并所有分区的处理结果

use polars::prelude::*;
use rayon::prelude::*;
use std::collections::HashMap;

use crate::config::Step;
use crate::context::{Context, Dataset, SharedState};
use crate::error::PipelineError;

/// 对单个分组执行子 pipeline。
fn process_one(
    partition: &DataFrame,
    shared: &SharedState,
    sub_pipeline: &[Step],
    group_columns: &[String],
) -> Result<DataFrame, PipelineError> {
    let mut sub_ctx = Context::from_shared(shared.clone());

    // 提取分组键值，供子 pipeline 中 write 路径模板替换
    let group_keys: HashMap<String, String> = group_columns
        .iter()
        .filter_map(|col_name| {
            partition.column(col_name.as_str()).ok().and_then(|s| {
                if s.is_empty() {
                    return None;
                }
                // 获取干净的字符串值（不带引号）
                let val = match s.get(0).unwrap() {
                    AnyValue::String(s) => s.to_string(),
                    AnyValue::StringOwned(s) => s.to_string(),
                    other => format!("{other}"),
                };
                Some((col_name.clone(), val))
            })
        })
        .collect();
    sub_ctx.set_group_keys(group_keys);

    sub_ctx.store("_group".into(), Dataset::Eager(partition.clone()));

    for sub_step in sub_pipeline {
        super::execute_step(sub_step, &mut sub_ctx)?;
    }

    let result_ds = sub_ctx.last()?.clone();
    match result_ds {
        Dataset::Eager(df) => Ok(df),
        Dataset::Lazy(lf) => Ok(lf.collect()?),
    }
}

/// 根据错误处理策略合并分组结果。
fn merge_results(
    results: Vec<Result<DataFrame, PipelineError>>,
    on_error: &str,
) -> Result<DataFrame, PipelineError> {
    let mut combined = Vec::new();
    let mut errors = 0usize;

    for result in results {
        match result {
            Ok(df) => combined.push(df),
            Err(e) => {
                errors += 1;
                if on_error == "skip" {
                    eprintln!("    警告: 分组处理失败，跳过: {e}");
                    continue;
                } else {
                    return Err(e);
                }
            }
        }
    }

    if combined.is_empty() {
        return Err(PipelineError::Operation(format!(
            "所有 {errors} 个分组处理均失败，无结果可合并"
        )));
    }

    if errors > 0 {
        eprintln!("    跳过 {errors} 个失败分组");
    }

    polars_core::utils::concat_df(&combined).map_err(PipelineError::Polars)
}

/// 将 GroupPositions 的每个条目拆分为独立的 DataFrame。
fn split_groups(df: &DataFrame, groups: &GroupPositions) -> Vec<DataFrame> {
    let mut partitions = Vec::with_capacity(groups.len());
    for g in groups.iter() {
        let indices: Vec<IdxSize> = match g {
            GroupsIndicator::Idx((_, idx)) => idx.to_vec(),
            GroupsIndicator::Slice([offset, len]) => (offset..offset + len).collect(),
        };
        if indices.is_empty() {
            continue;
        }
        let idx_ca = IdxCa::from_vec("".into(), indices);
        if let Ok(sub_df) = df.take(&idx_ca) {
            partitions.push(sub_df);
        }
    }
    partitions
}

/// 执行 group_apply 操作步骤。
pub fn execute(step: &Step, ctx: &mut Context) -> Result<(), PipelineError> {
    let group_columns = step
        .group_columns
        .as_ref()
        .ok_or_else(|| {
            PipelineError::MissingField("group_apply 操作缺少 group_columns 字段".into())
        })?;

    let sub_pipeline = step
        .sub_pipeline
        .as_ref()
        .ok_or_else(|| {
            PipelineError::MissingField("group_apply 操作缺少 pipeline 字段".into())
        })?;

    if sub_pipeline.is_empty() {
        return Err(PipelineError::Config(
            "group_apply 操作的 pipeline 不能为空".into(),
        ));
    }

    let parallel = step.parallel.unwrap_or(false);
    let max_concurrency = step.max_concurrency;
    let on_error = step.on_error.as_deref().unwrap_or("abort");

    // 1. 获取输入 DataFrame（lazy 先 collect）
    let input = ctx.resolve_input(step.input.as_deref())?;
    let df = match input {
        Dataset::Eager(df) => df.clone(),
        Dataset::Lazy(lf) => lf.clone().collect()?,
    };

    // 2. 按分组列分区
    let groups = df
        .group_by(group_columns.iter().map(|s| s.as_str()))
        .map_err(PipelineError::Polars)?;
    let group_positions = groups.get_groups();

    let partitions = split_groups(&df, group_positions);
    let total = partitions.len();
    eprintln!("    分组数: {total}");

    if total == 0 {
        return Err(PipelineError::Operation("分组结果为空".into()));
    }

    // 3. 提取共享状态
    let shared = ctx.shared_state();

    // 4. 执行处理（串行或并行）
    let results: Vec<Result<DataFrame, PipelineError>> = if parallel {
        let n_threads = max_concurrency.unwrap_or_else(|| {
            std::thread::available_parallelism()
                .map(|n| n.get())
                .unwrap_or(4)
        });
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(n_threads.min(total.max(1)))
            .build()
            .map_err(|e| {
                PipelineError::Operation(format!("创建线程池失败: {e}"))
            })?;

        pool.install(|| {
            partitions
                .par_iter()
                .map(|partition| process_one(partition, &shared, sub_pipeline, group_columns))
                .collect()
        })
    } else {
        partitions
            .iter()
            .enumerate()
            .map(|(i, partition)| {
                eprintln!("    分组 {}/{}", i + 1, total);
                process_one(partition, &shared, sub_pipeline, group_columns)
            })
            .collect()
    };

    // 5. 合并结果
    let combined = merge_results(results, on_error)?;
    let alias = step.alias.clone().unwrap_or_else(|| "group_applied".into());
    eprintln!(
        "    合并后: {} 行, {} 列",
        combined.height(),
        combined.width()
    );
    ctx.store(alias, Dataset::Eager(combined));

    Ok(())
}
