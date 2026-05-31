//! Spark-SQL 引擎。

mod parser;
mod planner;
mod sample_parse;

use super::dataframe::DataFrame;

pub use sample_parse::TableSampleSpec;

/// `session.sql()` 返回类型。
#[derive(Debug)]
pub enum SqlResult {
    DataFrame(DataFrame),
    Tables(Vec<String>),
    Schema {
        name: String,
        columns: Vec<(String, String)>,
    },
    TableCreated {
        name: String,
        row_count: usize,
        columns: Vec<(String, String)>,
        source: Option<String>,
    },
    Exported {
        name: String,
        path: String,
        format: String,
        row_count: usize,
    },
    Ok(String),
}

pub fn execute_sql(
    session: &crate::session::ElephantSession,
    statement: &str,
) -> Result<SqlResult, elephant_common::error::PipelineError> {
    let (sql, table_sample) = sample_parse::strip_tablesample(statement)?;
    let stmt = parser::parse_one_statement(&sql)?;
    planner::plan_statement(session, stmt, table_sample)
}
