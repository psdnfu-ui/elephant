//! TableCatalog 与 SaveMode。

use elephant_common::error::PipelineError;

/// 写入模式（对齐 Spark SaveMode）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SaveMode {
    #[default]
    ErrorIfExists,
    Append,
    Overwrite,
    Ignore,
}

/// Session 内表目录。
pub struct TableCatalog<'a> {
    session: &'a crate::session::ElephantSession,
}

impl<'a> TableCatalog<'a> {
    pub(crate) fn new(session: &'a crate::session::ElephantSession) -> Self {
        Self { session }
    }

    pub fn list_tables(&self, _database: &str) -> Result<Vec<String>, PipelineError> {
        Ok(self.session.list_tables())
    }

    pub fn drop_table(&self, name: &str) -> Result<(), PipelineError> {
        self.session
            .drop_table(name, false)
            .map(|_| ())
    }
}

impl SaveMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::ErrorIfExists => "errorifexists",
            Self::Append => "append",
            Self::Overwrite => "overwrite",
            Self::Ignore => "ignore",
        }
    }
}
