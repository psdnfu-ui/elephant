//! sample 操作：从数据集中随机取样。
//!
//! 支持两种取样方式：
//! - `n`：按行数取样（绝对数量）
//! - `fraction`：按比例取样（0.0~1.0）
//!
//! 可选参数：
//! - `seed`：随机种子，保证结果可重现
//! - `with_replacement`：是否允许重复取样（默认 false）
//! - `shuffle`：是否打乱结果（默认 false）

use polars::prelude::*;

use elephant_interface::config::Step;
use crate::context::{ExecutionContext, Dataset};
use elephant_interface::error::PipelineError;

/// 执行 sample 操作步骤。
pub fn execute(step: &Step, ctx: &mut dyn ExecutionContext) -> Result<(), PipelineError> {
    // 校验：n 或 fraction 至少提供一个
    if step.n.is_none() && step.fraction.is_none() {
        return Err(PipelineError::MissingField(
            "sample 操作需要 n（取样行数）或 fraction（取样比例）字段".into(),
        ));
    }

    // 校验 fraction 范围
    if let Some(frac) = step.fraction {
        if !(0.0..=1.0).contains(&frac) {
            return Err(PipelineError::Config(format!(
                "sample 的 fraction 必须在 0.0~1.0 之间，当前值: {frac}"
            )));
        }
    }

    let seed = step.seed;
    let with_replacement = step.with_replacement.unwrap_or(false);
    let shuffle = step.shuffle.unwrap_or(false);

    let input = ctx.resolve_input(step.input.as_deref())?;
    let alias = step.alias.clone().unwrap_or_else(|| "sampled".into());

    match input {
        Dataset::Eager(df) => {
            let total = df.height();
            let sampled =
                sample_dataframe_eager(df.clone(), step, seed, with_replacement, shuffle, total)?;
            eprintln_sample_info(&sampled, total, step.fraction);
            ctx.store(alias, Dataset::Eager(sampled));
        }
        Dataset::Lazy(lf) => {
            if with_replacement {
                // with_replacement 暂不支持 lazy 模式，fallback 到 eager
                let df = lf.clone().collect().map_err(PipelineError::Polars)?;
                let total = df.height();
                let sampled = sample_dataframe_eager(df, step, seed, true, shuffle, total)?;
                eprintln_sample_info(&sampled, total, step.fraction);
                ctx.store(alias, Dataset::Eager(sampled));
            } else {
                let sampled_lf = sample_lazyframe(lf.clone(), step, seed, false)?;
                ctx.store(alias, Dataset::Lazy(sampled_lf));
            }
        }
    }

    Ok(())
}

/// Eager 模式：使用 Polars DataFrame 内置取样方法。
fn sample_dataframe_eager(
    df: DataFrame,
    step: &Step,
    seed: Option<u64>,
    with_replacement: bool,
    shuffle: bool,
    total: usize,
) -> Result<DataFrame, PipelineError> {
    if let Some(n) = step.n {
        if n == 0 {
            return Err(PipelineError::Config("sample 的 n 必须大于 0".into()));
        }
        let actual_n = if with_replacement { n } else { std::cmp::min(n, total) };
        let n_series = Series::new("".into(), vec![actual_n as u64]);
        Ok(df.sample_n(&n_series, with_replacement, shuffle, seed)?)
    } else if let Some(frac) = step.fraction {
        let frac_series = Series::new("".into(), vec![frac]);
        Ok(df.sample_frac(&frac_series, with_replacement, shuffle, seed)?)
    } else {
        unreachable!("caller should have validated n or fraction")
    }
}

/// Lazy 模式：通过行索引哈希生成伪随机排序列，排序后截断。
///
/// 使用 `with_row_index` + `hash` 表达式组合，保证在 lazy 查询计划内完成取样，
/// 避免提前 collect 导致的内存膨胀。相同 seed 产生相同取样结果。
fn sample_lazyframe(
    lf: LazyFrame,
    step: &Step,
    seed: Option<u64>,
    with_replacement: bool,
) -> Result<LazyFrame, PipelineError> {
    if with_replacement {
        return Err(PipelineError::Config(
            "sample 的 with_replacement=true 在 lazy/streaming 模式下暂不支持，请使用 eager 模式"
                .into(),
        ));
    }

    let s0 = seed.unwrap_or(0);
    let s1 = seed.unwrap_or(1);
    let s2 = seed.unwrap_or(2);
    let s3 = seed.unwrap_or(3);

    // 提前 clone 一份用于 fraction 模式下的 count 查询
    let lf_for_count = lf.clone();

    // 添加行索引，用 hash 生成伪随机列
    let with_rand = lf
        .with_row_index("__sample_idx__", None)
        .with_column(
            col("__sample_idx__")
                .hash(s0, s1, s2, s3)
                .alias("__sample_rand__"),
        );

    // 按随机列排序
    let sorted = with_rand.sort(
        vec!["__sample_rand__"],
        SortMultipleOptions::default().with_order_descending_multi(vec![false]),
    );

    if let Some(n) = step.n {
        if n == 0 {
            return Err(PipelineError::Config("sample 的 n 必须大于 0".into()));
        }
        Ok(sorted
            .limit(n as u32)
            .drop(vec!["__sample_idx__", "__sample_rand__"]))
    } else if let Some(fraction) = step.fraction {
        // 比例取样：先 count 获取总行数，再计算 limit
        let count_lf = lf_for_count.select([len()]);
        let count_df = count_lf.collect()?;
        let len_series = count_df
            .column("len")
            .map_err(|e| PipelineError::Operation(format!("count 结果异常: {e}")))?;
        let total = len_series
            .u32()
            .map_err(|e| PipelineError::Operation(format!("行数类型错误: {e}")))?
            .get(0)
            .unwrap_or(0) as usize;

        let limit_n = (total as f64 * fraction).ceil() as usize;
        let actual_n = std::cmp::max(1, limit_n);
        eprintln!(
            "    随机取样比例 {:.4}: 约 {} / {} 行（lazy 模式预估）",
            fraction, actual_n, total
        );
        Ok(sorted
            .limit(actual_n as u32)
            .drop(vec!["__sample_idx__", "__sample_rand__"]))
    } else {
        unreachable!("caller should have validated n or fraction")
    }
}

fn eprintln_sample_info(sampled: &DataFrame, total: usize, fraction: Option<f64>) {
    if let Some(frac) = fraction {
        eprintln!(
            "    随机取样比例 {:.4}: {} / {} 行",
            frac,
            sampled.height(),
            total
        );
    } else {
        eprintln!("    随机取样: {} / {} 行", sampled.height(), total);
    }
}
