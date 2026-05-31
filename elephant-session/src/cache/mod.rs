//! SQL SELECT 阶段缓存 — hash 目录 + manifest 复用。

mod fingerprint;
mod store;

pub use fingerprint::{
    combine_stage_keys, file_set_manifest_hash, node_stage_key, node_stage_key_str,
    runtime_digest, scan_source_key, table_source_key,
};
pub use store::{new_manifest, StageCache, StageManifest};

/// 阶段指纹：source_key + stage_key → `cache/{source_key}/{stage_key}/`。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StageFingerprint {
    pub source_key: String,
    pub stage_key: String,
}

impl StageFingerprint {
    pub fn new(source_key: impl Into<String>, stage_key: impl Into<String>) -> Self {
        Self {
            source_key: source_key.into(),
            stage_key: stage_key.into(),
        }
    }
}
