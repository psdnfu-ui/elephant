//! DataFrameWriter — df.write() 入口。

use elephant_common::error::PipelineError;

use super::catalog::SaveMode;
use super::dataframe::DataFrame;

/// 写入 API（对齐 df.write.mode().parquet()）。
pub struct DataFrameWriter<'a> {
    pub(crate) df: &'a DataFrame,
    pub(crate) mode: SaveMode,
}

impl<'a> DataFrameWriter<'a> {
    pub(crate) fn new(df: &'a DataFrame) -> Self {
        Self {
            df,
            mode: SaveMode::default(),
        }
    }

    pub fn mode(mut self, mode: SaveMode) -> Self {
        self.mode = mode;
        self
    }

    pub fn parquet(self, path: &str) -> Result<(), PipelineError> {
        self.df
            .session
            .write_dataframe(self.df, path, "parquet", self.mode)
    }

    pub fn csv(self, path: &str) -> Result<(), PipelineError> {
        self.df
            .session
            .write_dataframe(self.df, path, "csv", self.mode)
    }

    pub fn save_as_table(self, name: &str) -> Result<(), PipelineError> {
        self.df
            .session
            .save_as_table(self.df, name, self.mode)
    }
}
