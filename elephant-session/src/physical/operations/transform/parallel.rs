//! batch 内行级并行工具（rayon）。

use rayon::prelude::*;

pub const PARALLEL_ROW_THRESHOLD: usize = 512;

pub fn should_parallel_rows(n: usize) -> bool {
    n >= PARALLEL_ROW_THRESHOLD
}

/// 按行索引并行 map，结果保序。
pub fn par_map_rows<T: Send>(
    n: usize,
    f: impl Fn(usize) -> T + Send + Sync,
) -> Vec<T> {
    if should_parallel_rows(n) {
        (0..n).into_par_iter().map(f).collect()
    } else {
        (0..n).map(f).collect()
    }
}

/// 行展开结果块（explode / json_explode 等）。
#[derive(Debug, Default)]
pub struct RowExpandChunk {
    pub values: Vec<Option<String>>,
    pub row_map: Vec<usize>,
}

impl RowExpandChunk {
    pub fn push_null(&mut self, row: usize) {
        self.values.push(None);
        self.row_map.push(row);
    }

    pub fn push_items(&mut self, row: usize, items: &[String]) {
        if items.is_empty() {
            self.push_null(row);
            return;
        }
        for item in items {
            self.values.push(Some(item.clone()));
            self.row_map.push(row);
        }
    }
}

/// 按行并行展开，主线程顺序合并各块（rayon collect 保行序）。
pub fn par_expand_rows(
    n: usize,
    f: impl Fn(usize) -> RowExpandChunk + Send + Sync,
) -> (Vec<Option<String>>, Vec<usize>) {
    let chunks = par_map_rows(n, f);
    let mut values = Vec::new();
    let mut row_map = Vec::new();
    for chunk in chunks {
        values.extend(chunk.values);
        row_map.extend(chunk.row_map);
    }
    (values, row_map)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn par_map_rows_preserves_order() {
        let out = par_map_rows(1000, |i| i * 2);
        assert_eq!(out.len(), 1000);
        assert_eq!(out[0], 0);
        assert_eq!(out[999], 1998);
    }

    #[test]
    fn par_expand_rows_merges_in_row_order() {
        let (values, row_map) = par_expand_rows(600, |row| {
            let mut chunk = RowExpandChunk::default();
            chunk.push_items(row, &[format!("a{row}"), format!("b{row}")]);
            chunk
        });
        assert_eq!(values.len(), 1200);
        assert_eq!(row_map.len(), 1200);
        assert_eq!(values[0].as_deref(), Some("a0"));
        assert_eq!(row_map[1], 0);
        assert_eq!(row_map[2], 1);
    }
}
