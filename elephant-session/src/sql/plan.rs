//! Lazy 逻辑计划节点。

use std::sync::Arc;

use elephant_common::config::{AggregationDef, ConditionRule, ExpressionDef, GlobColumnsSpec, TransformDef};

/// 列表达式占位（v1 简化）。
#[derive(Debug, Clone)]
pub enum Expr {
    Column(String),
    Literal(String),
}

impl Expr {
    pub fn col(name: impl Into<String>) -> Self {
        Self::Column(name.into())
    }

    pub fn eq(self, value: impl Into<String>) -> Self {
        let _ = value;
        self
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JoinType {
    Inner,
    Left,
    Right,
}

impl JoinType {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Inner => "inner",
            Self::Left => "left",
            Self::Right => "right",
        }
    }
}

/// CSV Scan 选项（CREATE TABLE OPTIONS 或 DataFrameReader）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CsvScanOptions {
    pub has_header: bool,
    pub column_names: Option<Vec<String>>,
    pub separator: String,
}

impl Default for CsvScanOptions {
    fn default() -> Self {
        Self {
            has_header: true,
            column_names: None,
            separator: ",".into(),
        }
    }
}

/// Lazy 逻辑计划。
#[derive(Debug, Clone)]
pub enum LogicalPlan {
    Scan {
        paths: Vec<String>,
        format: ScanFormat,
        alias: Option<String>,
        csv_options: Option<CsvScanOptions>,
        glob_columns: Option<GlobColumnsSpec>,
    },
    TableScan {
        name: String,
    },
    Filter {
        input: Arc<LogicalPlan>,
        conditions: Vec<ConditionRule>,
    },
    /// `WHERE` / `HAVING col IN (SELECT ...)` — 子查询先物化，再按 isin/notin 过滤。
    InSubqueryFilter {
        input: Arc<LogicalPlan>,
        column: String,
        subquery: Arc<LogicalPlan>,
        subquery_column: String,
        negated: bool,
    },
    Project {
        input: Arc<LogicalPlan>,
        columns: Option<Vec<String>>,
    },
    Limit {
        input: Arc<LogicalPlan>,
        n: usize,
    },
    Join {
        left: Arc<LogicalPlan>,
        right: Arc<LogicalPlan>,
        on: Vec<String>,
        how: JoinType,
    },
    GroupBy {
        input: Arc<LogicalPlan>,
        keys: Vec<String>,
        aggregations: Vec<AggregationDef>,
    },
    Union {
        inputs: Vec<Arc<LogicalPlan>>,
    },
    Sort {
        input: Arc<LogicalPlan>,
        by: Vec<String>,
        limit: Option<usize>,
    },
    Distinct {
        input: Arc<LogicalPlan>,
    },
    Transform {
        input: Arc<LogicalPlan>,
        transforms: Vec<TransformDef>,
        /// SQL planner 下推的 transform 依赖列（裁剪宽表输入）。
        input_columns: Option<Vec<String>>,
    },
    WithColumns {
        input: Arc<LogicalPlan>,
        expressions: Vec<ExpressionDef>,
    },
    /// SQL `TABLESAMPLE (N ROWS | P PERCENT)` — 全局随机抽样。
    Sample {
        input: Arc<LogicalPlan>,
        n: Option<usize>,
        fraction: Option<f64>,
        seed: Option<u64>,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScanFormat {
    Parquet,
    Csv,
}

impl LogicalPlan {
    pub fn scan_parquet(paths: Vec<String>) -> Self {
        Self::Scan {
            paths,
            format: ScanFormat::Parquet,
            alias: None,
            csv_options: None,
            glob_columns: None,
        }
    }

    pub fn scan_csv(paths: Vec<String>) -> Self {
        Self::scan_csv_with_options(paths, None)
    }

    pub fn scan_csv_with_options(paths: Vec<String>, csv_options: Option<CsvScanOptions>) -> Self {
        Self::Scan {
            paths,
            format: ScanFormat::Csv,
            alias: None,
            csv_options,
            glob_columns: None,
        }
    }

    pub fn table(name: impl Into<String>) -> Self {
        Self::TableScan { name: name.into() }
    }

    /// 若查询含 LIMIT（或 Sort.limit），返回行数上限。
    pub fn display_row_limit(&self) -> Option<usize> {
        match self {
            Self::Limit { n, .. } => Some(*n),
            Self::Sort { limit: Some(n), .. } => Some(*n),
            Self::Filter { input, .. }
            | Self::InSubqueryFilter { input, .. }
            | Self::Project { input, .. }
            | Self::Distinct { input, .. }
            | Self::Transform { input, .. }
            | Self::WithColumns { input, .. }
            | Self::Sample { input, .. } => input.display_row_limit(),
            Self::Sort { input, limit: None, .. } => input.display_row_limit(),
            Self::GroupBy { input, .. } => input.display_row_limit(),
            Self::Join { left, .. } => left.display_row_limit(),
            Self::Union { inputs, .. } => {
                inputs.iter().filter_map(|p| p.display_row_limit()).min()
            }
            Self::Scan { .. } | Self::TableScan { .. } => None,
        }
    }
}

#[cfg(test)]
mod display_row_limit_tests {
    use std::sync::Arc;

    use super::LogicalPlan;

    #[test]
    fn limit_at_top_level() {
        let plan = LogicalPlan::Limit {
            input: Arc::new(LogicalPlan::table("t")),
            n: 10,
        };
        assert_eq!(plan.display_row_limit(), Some(10));
    }

    #[test]
    fn limit_under_project() {
        let plan = LogicalPlan::Project {
            input: Arc::new(LogicalPlan::Limit {
                input: Arc::new(LogicalPlan::table("t")),
                n: 5,
            }),
            columns: None,
        };
        assert_eq!(plan.display_row_limit(), Some(5));
    }
}
