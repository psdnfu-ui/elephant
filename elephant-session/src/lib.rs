//! elephant-session — Spark 风格运行时入口。

pub mod cache;
pub mod logging;
pub mod physical;
pub mod pipeline;
pub mod runtime;
pub mod session;
pub mod sql;

pub use elephant_common::{
    CliRunArgs, FileSet, PipelineConfig, PipelineHints, Step, TaskConfig, WriteMergeMode, parse_config,
    parse_config_file,
};
pub use pipeline::{run_pipeline, run_pipeline_from_str};
pub use runtime::{Dataset, ExecutionContext, GroupScope, RuntimeConfig, SharedState};
pub use session::ElephantSession;
pub use logging::LogSink;
pub use sql::{
    DataFrame, DataFrameReader, DataFrameWriter, GroupedDataFrame, JoinType, LogicalPlan,
    QueryPreview, SaveMode, SqlResult, TableCatalog,
};
