//! 文件分区：round-robin 与按大小贪心装箱（仅分配读任务，不涉及 hash）。

use std::fs;
use std::path::PathBuf;

use elephant_common::error::PipelineError;

/// Round-robin 均分整数索引到 n 组。
pub fn partition_indices(count: usize, n: usize) -> Vec<Vec<usize>> {
    if n == 0 || count == 0 {
        return vec![];
    }
    let mut parts: Vec<Vec<usize>> = (0..n).map(|_| Vec::new()).collect();
    for i in 0..count {
        parts[i % n].push(i);
    }
    parts.into_iter().filter(|p| !p.is_empty()).collect()
}

/// Round-robin 均分文件到 n 组。
pub fn partition_paths(paths: &[PathBuf], n: usize) -> Vec<Vec<PathBuf>> {
    if n == 0 || paths.is_empty() {
        return vec![];
    }
    let mut parts: Vec<Vec<PathBuf>> = (0..n).map(|_| Vec::new()).collect();
    for (i, p) in paths.iter().enumerate() {
        parts[i % n].push(p.clone());
    }
    parts.into_iter().filter(|p| !p.is_empty()).collect()
}

/// 按文件大小贪心装箱，减少 reader 负载倾斜。
pub fn partition_paths_by_size(paths: &[PathBuf], n: usize) -> Result<Vec<Vec<PathBuf>>, PipelineError> {
    if n == 0 || paths.is_empty() {
        return Ok(vec![]);
    }
    let mut sized: Vec<(u64, PathBuf)> = paths
        .iter()
        .map(|p| {
            let size = fs::metadata(p).map(|m| m.len()).unwrap_or(0);
            (size, p.clone())
        })
        .collect();
    sized.sort_by_key(|b| std::cmp::Reverse(b.0));

    let mut groups: Vec<(u64, Vec<PathBuf>)> = (0..n).map(|_| (0, Vec::new())).collect();
    for (size, path) in sized {
        let idx = groups
            .iter()
            .enumerate()
            .min_by_key(|(_, (total, _))| *total)
            .map(|(i, _)| i)
            .unwrap_or(0);
        groups[idx].0 += size;
        groups[idx].1.push(path);
    }
    Ok(groups.into_iter().map(|(_, files)| files).filter(|g| !g.is_empty()).collect())
}
