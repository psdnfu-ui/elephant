//! DataFrameReader — session.read() 入口。

use elephant_common::error::PipelineError;

use super::dataframe::DataFrame;
use super::plan::LogicalPlan;
use crate::session::SessionRef;

/// 读取 API（对齐 spark.read）。
pub struct DataFrameReader {
    session: SessionRef,
}

impl DataFrameReader {
    pub(crate) fn new(session: SessionRef) -> Self {
        Self { session }
    }

    pub fn parquet(self, path: impl AsRef<str>) -> Result<DataFrame, PipelineError> {
        Ok(DataFrame::new(
            LogicalPlan::scan_parquet(vec![path.as_ref().to_string()]),
            self.session,
        ))
    }

    pub fn csv(self, path: impl AsRef<str>) -> Result<DataFrame, PipelineError> {
        Ok(DataFrame::new(
            LogicalPlan::scan_csv(vec![path.as_ref().to_string()]),
            self.session,
        ))
    }

    pub fn load(self, path: impl AsRef<str>, format: &str) -> Result<DataFrame, PipelineError> {
        match format {
            "parquet" => self.parquet(path),
            "csv" => self.csv(path),
            other => Err(PipelineError::Config(format!("unsupported format: {other}"))),
        }
    }
}
