//! 算子公共辅助函数。
//!
//! v0.15.1: 从各算子中提取重复模式，统一管理。

use polars::prelude::*;

use elephant_interface::config::Step;
use crate::context::Dataset;

/// 解析别名：优先使用 step.alias，否则使用默认值。
#[inline]
pub fn resolve_alias(step: &Step, default: &str) -> String {
    step.alias.clone().unwrap_or_else(|| default.to_string())
}

/// 对 LazyFrame 应用 output_columns 裁剪。
pub fn apply_output_columns_lf(lf: LazyFrame, step: &Step) -> LazyFrame {
    if let Some(ref cols) = step.output_columns {
        let exprs: Vec<Expr> = cols.iter().map(|c| col(PlSmallStr::from(c.as_str()))).collect();
        lf.select(&exprs)
    } else {
        lf
    }
}

/// 对 DataFrame 应用 output_columns 裁剪。
pub fn apply_output_columns_df(df: DataFrame, step: &Step) -> Result<DataFrame, PolarsError> {
    if let Some(ref cols) = step.output_columns {
        let col_names: Vec<&str> = cols.iter().map(|c| c.as_str()).collect();
        df.select(col_names)
    } else {
        Ok(df)
    }
}

/// 将 match Eager/Lazy 的公共 store 逻辑封装。
///
/// 用法：
/// ```ignore
/// let result = process_eager_or_lazy(input, step, ctx, |df| eager_fn(df), |lf| lazy_fn(lf))?;
/// ```
pub fn with_dataset<T>(
    input: &Dataset,
    eager_fn: impl FnOnce(&DataFrame) -> Result<T, polars::prelude::PolarsError>,
    lazy_fn: impl FnOnce(&LazyFrame) -> T,
) -> Result<T, polars::prelude::PolarsError> {
    match input {
        Dataset::Eager(df) => eager_fn(df),
        Dataset::Lazy(lf) => Ok(lazy_fn(lf)),
    }
}
