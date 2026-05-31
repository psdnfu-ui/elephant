//! ElephantSession — 唯一运行时入口（对齐 SparkSession）。

mod elephant_session;
mod plan_executor;

pub use elephant_session::ElephantSession;
pub(crate) use elephant_session::SessionRef;
