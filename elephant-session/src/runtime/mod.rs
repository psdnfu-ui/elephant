//! elephant-context — 运行时上下文与数据集管理（Arrow 版本）。

pub mod context;
pub mod scoped;

// 重导出常用类型
pub use context::{Context, Dataset, ExecutionContext, RuntimeConfig, SharedState};
pub use scoped::GroupScope;
