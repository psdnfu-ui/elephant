//! 阶段指纹：source_key / stage_key 计算。

use std::path::Path;

use elephant_common::FileSet;
use serde::Serialize;
use xxhash_rust::xxh3::xxh3_64;

use crate::runtime::RuntimeConfig;

/// 16 位 hex 摘要。
pub fn digest64(data: &[u8]) -> String {
    format!("{:016x}", xxh3_64(data))
}

/// 分片 manifest：path + size + mtime。
pub fn file_set_manifest_hash(fs: &FileSet) -> String {
    let mut parts: Vec<String> = fs
        .files()
        .iter()
        .filter_map(|p| file_entry_fingerprint(p).ok())
        .collect();
    parts.sort();
    digest64(parts.join("|").as_bytes())
}

fn file_entry_fingerprint(path: &Path) -> Result<String, std::io::Error> {
    let meta = std::fs::metadata(path)?;
    let mtime = meta
        .modified()
        .ok()
        .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
        .map(|d| d.as_secs())
        .unwrap_or(0);
    Ok(format!(
        "{}:{}:{}",
        path.display(),
        meta.len(),
        mtime
    ))
}

/// 注册表 / 临时表的 source_key。
pub fn table_source_key(name: &str, fs: &FileSet) -> String {
    digest64(format!("table:{name}:{}", file_set_manifest_hash(fs)).as_bytes())
}

/// 直接 scan 外部路径的 source_key。
pub fn scan_source_key(paths: &[String]) -> String {
    let mut entries: Vec<String> = paths
        .iter()
        .filter_map(|p| file_entry_fingerprint(Path::new(p)).ok())
        .collect();
    entries.sort();
    digest64(format!("scan:{}", entries.join("|")).as_bytes())
}

/// 影响结果语义的运行时配置摘要。
pub fn runtime_digest(cfg: &RuntimeConfig) -> String {
    let shard = cfg.shard_size_mb.unwrap_or(16);
    digest64(format!("shard_size_mb={shard}").as_bytes())
}

/// 链式 stage_key：xxh3(parent + op + params + runtime)。
pub fn node_stage_key(parent: &str, op: &str, params: &impl Serialize, cfg: &RuntimeConfig) -> String {
    let params_json = serde_json::to_string(params).unwrap_or_else(|_| "{}".into());
    node_stage_key_str(parent, op, &params_json, cfg)
}

/// 与 [`node_stage_key`] 相同，但 params 已是稳定字符串（如 `Debug` 或手工 JSON）。
pub fn node_stage_key_str(parent: &str, op: &str, params: &str, cfg: &RuntimeConfig) -> String {
    let payload = format!(
        "{parent}|{op}|{params}|{}",
        runtime_digest(cfg)
    );
    digest64(payload.as_bytes())
}

/// Join / Union 等多输入节点的 parent 组合键。
pub fn combine_stage_keys(keys: &[&str]) -> String {
    let mut sorted: Vec<&str> = keys.to_vec();
    sorted.sort();
    digest64(sorted.join("+").as_bytes())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn same_params_same_stage_key() {
        let cfg = RuntimeConfig::default();
        let a = node_stage_key("parent", "filter", &serde_json::json!({"col": "x"}), &cfg);
        let b = node_stage_key("parent", "filter", &serde_json::json!({"col": "x"}), &cfg);
        assert_eq!(a, b);
    }

    #[test]
    fn different_op_different_stage_key() {
        let cfg = RuntimeConfig::default();
        let a = node_stage_key("parent", "filter", &serde_json::json!({}), &cfg);
        let b = node_stage_key("parent", "transform", &serde_json::json!({}), &cfg);
        assert_ne!(a, b);
    }

    #[test]
    fn file_manifest_changes_with_content() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("a.parquet");
        std::fs::write(&path, b"v1").unwrap();
        let fs1 = FileSet::single(path.clone());
        let h1 = file_set_manifest_hash(&fs1);
        std::fs::write(&path, b"v2-longer").unwrap();
        let fs2 = FileSet::single(path);
        let h2 = file_set_manifest_hash(&fs2);
        assert_ne!(h1, h2);
    }
}
