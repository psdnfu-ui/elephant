//! 阶段缓存目录与 manifest 读写。

use std::path::PathBuf;

use elephant_common::error::PipelineError;
use elephant_common::FileSet;
use serde::{Deserialize, Serialize};

use super::StageFingerprint;

const MANIFEST_VERSION: u32 = 1;
const MANIFEST_NAME: &str = "manifest.json";

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StageManifest {
    pub version: u32,
    pub op: String,
    pub source_key: String,
    pub stage_key: String,
    pub parent_stage_key: String,
    pub files: Vec<String>,
    pub row_count: usize,
    pub created_at: String,
}

#[derive(Debug, Clone)]
pub struct StageCache {
    workspace: PathBuf,
}

impl StageCache {
    pub fn new(workspace: impl Into<PathBuf>) -> Self {
        Self {
            workspace: workspace.into(),
        }
    }

    pub fn root(&self) -> PathBuf {
        self.workspace.join("cache")
    }

    pub fn dir(&self, fp: &StageFingerprint) -> PathBuf {
        self.root().join(&fp.source_key).join(&fp.stage_key)
    }

    pub fn try_load(&self, fp: &StageFingerprint) -> Option<FileSet> {
        let dir = self.dir(fp);
        let manifest_path = dir.join(MANIFEST_NAME);
        let content = std::fs::read_to_string(&manifest_path).ok()?;
        let manifest: StageManifest = serde_json::from_str(&content).ok()?;
        if manifest.version != MANIFEST_VERSION
            || manifest.source_key != fp.source_key
            || manifest.stage_key != fp.stage_key
        {
            return None;
        }
        let mut paths = Vec::new();
        for rel in &manifest.files {
            let abs = dir.join(rel);
            if !abs.is_file() {
                return None;
            }
            paths.push(abs);
        }
        if paths.is_empty() {
            return None;
        }
        Some(FileSet::new(paths))
    }

    pub fn commit(
        &self,
        fp: &StageFingerprint,
        fs: &FileSet,
        meta: StageManifest,
    ) -> Result<(), PipelineError> {
        let dir = self.dir(fp);
        std::fs::create_dir_all(&dir).map_err(|e| {
            PipelineError::Config(format!("创建缓存目录 {} 失败: {e}", dir.display()))
        })?;

        let mut rel_files = Vec::new();
        for (i, src) in fs.files().iter().enumerate() {
            let name = format!("shard_{i:03}.parquet");
            let dest = dir.join(&name);
            if src != &dest {
                if std::fs::rename(src, &dest).is_err() {
                    std::fs::copy(src, &dest).map_err(|e| {
                        PipelineError::Config(format!(
                            "复制缓存分片 {} → {} 失败: {e}",
                            src.display(),
                            dest.display()
                        ))
                    })?;
                    let _ = std::fs::remove_file(src);
                }
            }
            rel_files.push(name);
        }

        let manifest = StageManifest {
            files: rel_files,
            ..meta
        };
        let manifest_path = dir.join(MANIFEST_NAME);
        let json = serde_json::to_string_pretty(&manifest)
            .map_err(|e| PipelineError::Config(format!("序列化 manifest 失败: {e}")))?;
        std::fs::write(&manifest_path, json).map_err(|e| {
            PipelineError::Config(format!("写入 manifest {} 失败: {e}", manifest_path.display()))
        })?;
        Ok(())
    }

    pub fn prepare_dir(&self, fp: &StageFingerprint) -> Result<PathBuf, PipelineError> {
        let dir = self.dir(fp);
        std::fs::create_dir_all(&dir).map_err(|e| {
            PipelineError::Config(format!("创建阶段目录 {} 失败: {e}", dir.display()))
        })?;
        Ok(dir)
    }

    /// 删除 `{workspace}/cache/` 下全部阶段缓存，返回 (目录数, 字节数)。
    pub fn clear_all(&self) -> Result<(usize, u64), PipelineError> {
        let root = self.root();
        if !root.exists() {
            return Ok((0, 0));
        }
        let (dirs, bytes) = dir_stats(&root);
        std::fs::remove_dir_all(&root).map_err(|e| {
            PipelineError::Config(format!("删除缓存目录 {} 失败: {e}", root.display()))
        })?;
        Ok((dirs, bytes))
    }
}

fn dir_stats(path: &std::path::Path) -> (usize, u64) {
    let mut dirs = 0usize;
    let mut bytes = 0u64;
    let Ok(entries) = std::fs::read_dir(path) else {
        return (0, 0);
    };
    for entry in entries.flatten() {
        let p = entry.path();
        if p.is_dir() {
            dirs += 1;
            let (sub_dirs, sub_bytes) = dir_stats(&p);
            dirs += sub_dirs;
            bytes += sub_bytes;
        } else if let Ok(meta) = entry.metadata() {
            bytes += meta.len();
        }
    }
    (dirs, bytes)
}

pub fn new_manifest(
    op: impl Into<String>,
    fp: &StageFingerprint,
    parent_stage_key: impl Into<String>,
    row_count: usize,
) -> StageManifest {
    StageManifest {
        version: MANIFEST_VERSION,
        op: op.into(),
        source_key: fp.source_key.clone(),
        stage_key: fp.stage_key.clone(),
        parent_stage_key: parent_stage_key.into(),
        files: Vec::new(),
        row_count,
        created_at: chrono_lite_now(),
    }
}

fn chrono_lite_now() -> String {
    use std::time::{SystemTime, UNIX_EPOCH};
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs().to_string())
        .unwrap_or_else(|_| "0".into())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn commit_and_reload() {
        let dir = tempfile::tempdir().expect("tempdir");
        let cache = StageCache::new(dir.path());
        let fp = StageFingerprint {
            source_key: "src001".into(),
            stage_key: "stg002".into(),
        };
        let work = cache.prepare_dir(&fp).expect("prepare");
        let shard = work.join("shard_000.parquet");
        std::fs::write(&shard, b"data").expect("write shard");

        let fs = FileSet::single(shard);
        cache
            .commit(
                &fp,
                &fs,
                new_manifest("filter", &fp, "src001", 1),
            )
            .expect("commit");

        let loaded = cache.try_load(&fp).expect("hit");
        assert_eq!(loaded.len(), 1);
        assert!(loaded.files()[0].exists());
    }

    #[test]
    fn missing_shard_is_miss() {
        let dir = tempfile::tempdir().expect("tempdir");
        let cache = StageCache::new(dir.path());
        let fp = StageFingerprint {
            source_key: "src001".into(),
            stage_key: "stg002".into(),
        };
        let work = cache.prepare_dir(&fp).expect("prepare");
        let manifest = new_manifest("filter", &fp, "src001", 0);
        let json = serde_json::to_string_pretty(&StageManifest {
            files: vec!["shard_000.parquet".into()],
            ..manifest
        })
        .unwrap();
        std::fs::write(work.join(MANIFEST_NAME), json).expect("manifest");
        assert!(cache.try_load(&fp).is_none());
    }

    #[test]
    fn clear_all_removes_cache() {
        let dir = tempfile::tempdir().expect("tempdir");
        let cache = StageCache::new(dir.path());
        let fp = StageFingerprint {
            source_key: "src001".into(),
            stage_key: "stg002".into(),
        };
        let work = cache.prepare_dir(&fp).expect("prepare");
        let shard = work.join("shard_000.parquet");
        std::fs::write(&shard, b"data").expect("write shard");
        let fs = FileSet::single(shard);
        cache
            .commit(
                &fp,
                &fs,
                new_manifest("filter", &fp, "src001", 1),
            )
            .expect("commit");
        assert!(cache.try_load(&fp).is_some());

        let (dirs, bytes) = cache.clear_all().expect("clear");
        assert!(dirs > 0 || bytes > 0);
        assert!(cache.try_load(&fp).is_none());
        assert!(!cache.root().exists());
    }
}
