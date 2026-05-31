//! catalog.toml 读写与 Parquet 分片迁入表目录。

use std::collections::HashMap;
use std::path::{Path, PathBuf};

use elephant_common::FileSet;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy)]
pub struct ShardMoveStats {
    pub shard_count: usize,
    pub total_bytes: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
struct CatalogFile {
    #[serde(default)]
    tables: HashMap<String, TableEntry>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct TableEntry {
    files: Vec<String>,
}

/// 工作区表目录。
#[derive(Debug, Clone)]
pub struct WorkspaceCatalog {
    workspace: PathBuf,
    data: CatalogFile,
}

impl WorkspaceCatalog {
    pub fn catalog_path(workspace: &Path) -> PathBuf {
        workspace.join("catalog.toml")
    }

    pub fn load(workspace: &Path) -> Result<Self, String> {
        std::fs::create_dir_all(workspace)
            .map_err(|e| format!("无法创建工作区 {}: {e}", workspace.display()))?;
        let path = Self::catalog_path(workspace);
        if !path.exists() {
            return Ok(Self {
                workspace: workspace.to_path_buf(),
                data: CatalogFile::default(),
            });
        }
        let content =
            std::fs::read_to_string(&path).map_err(|e| format!("读取 catalog.toml 失败: {e}"))?;
        if content.trim().is_empty() {
            return Ok(Self {
                workspace: workspace.to_path_buf(),
                data: CatalogFile::default(),
            });
        }
        let data: CatalogFile =
            toml::from_str(&content).map_err(|e| format!("解析 catalog.toml 失败: {e}"))?;
        Ok(Self {
            workspace: workspace.to_path_buf(),
            data,
        })
    }

    pub fn save(&self) -> Result<(), String> {
        std::fs::create_dir_all(&self.workspace)
            .map_err(|e| format!("无法创建工作区 {}: {e}", self.workspace.display()))?;
        let path = Self::catalog_path(&self.workspace);
        let content = toml::to_string_pretty(&self.data)
            .map_err(|e| format!("序列化 catalog.toml 失败: {e}"))?;
        std::fs::write(&path, content).map_err(|e| format!("写入 catalog.toml 失败: {e}"))?;
        Ok(())
    }

    pub fn list_tables(&self) -> Vec<String> {
        let mut names: Vec<_> = self.data.tables.keys().cloned().collect();
        names.sort();
        names
    }

    pub fn drop_table(&mut self, name: &str) -> Result<(), String> {
        self.data.tables.remove(name);
        let dir = self.table_dir(name);
        if dir.exists() {
            std::fs::remove_dir_all(&dir)
                .map_err(|e| format!("删除表目录 {} 失败: {e}", dir.display()))?;
        }
        Ok(())
    }

    /// 将物化分片迁入 `{workspace}/tables/{name}/`（rename 优先），更新 catalog。
    pub fn register_table(
        &mut self,
        name: &str,
        source: &FileSet,
    ) -> Result<(FileSet, ShardMoveStats), String> {
        if name.is_empty() {
            return Err("表名不能为空".into());
        }
        self.drop_table(name)?;

        let dest_dir = self.table_dir(name);
        std::fs::create_dir_all(&dest_dir)
            .map_err(|e| format!("创建表目录 {} 失败: {e}", dest_dir.display()))?;

        let mut rel_paths = Vec::new();
        let mut abs_paths = Vec::new();
        let mut total_bytes = 0u64;
        for (i, src) in source.files().iter().enumerate() {
            let file_name = format!("shard_{i:03}.parquet");
            let dest = dest_dir.join(&file_name);
            if std::fs::rename(src, &dest).is_err() {
                std::fs::copy(src, &dest)
                    .map_err(|e| format!("复制 {} → {} 失败: {e}", src.display(), dest.display()))?;
                std::fs::remove_file(src)
                    .map_err(|e| format!("删除源分片 {} 失败: {e}", src.display()))?;
            }
            if let Ok(meta) = std::fs::metadata(&dest) {
                total_bytes += meta.len();
            }
            let rel = format!("tables/{name}/{file_name}");
            rel_paths.push(rel);
            abs_paths.push(dest);
        }

        self.data.tables.insert(
            name.to_string(),
            TableEntry { files: rel_paths },
        );

        let stats = ShardMoveStats {
            shard_count: abs_paths.len(),
            total_bytes,
        };
        Ok((FileSet::new(abs_paths), stats))
    }

    pub fn to_file_sets(&self) -> HashMap<String, FileSet> {
        let mut out = HashMap::new();
        for (name, entry) in &self.data.tables {
            let paths: Vec<PathBuf> = entry
                .files
                .iter()
                .map(|rel| self.workspace.join(rel))
                .filter(|p| p.exists())
                .collect();
            if !paths.is_empty() {
                out.insert(name.clone(), FileSet::new(paths));
            }
        }
        out
    }

    fn table_dir(&self, name: &str) -> PathBuf {
        self.workspace.join("tables").join(name)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn register_and_reload() {
        let dir = tempfile::tempdir().expect("tempdir");
        let src = dir.path().join("src.parquet");
        std::fs::write(&src, b"not real parquet").ok();

        let mut cat = WorkspaceCatalog::load(dir.path()).expect("load");
        let fs = FileSet::new(vec![src.clone()]);
        let (stable, stats) = cat.register_table("t", &fs).expect("register");
        assert_eq!(stable.files().len(), 1);
        assert_eq!(stats.shard_count, 1);
        assert!(!src.exists(), "rename 后源分片应不存在");
        cat.save().expect("save");
        assert!(WorkspaceCatalog::catalog_path(dir.path()).exists());

        let cat2 = WorkspaceCatalog::load(dir.path()).expect("reload");
        let tables = cat2.to_file_sets();
        assert!(tables.contains_key("t"));
    }
}
