//! 工作区表目录（`{workspace}/catalog.toml` + `tables/`）。

mod store;

pub use store::{ShardMoveStats, WorkspaceCatalog};
