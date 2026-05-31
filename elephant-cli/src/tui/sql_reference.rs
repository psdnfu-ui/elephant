//! TUI SQL 语句与子句参考（内容来自仓库根目录 `SQL_REFERENCE.md`）。

const SQL_DOC: &str = include_str!("../../../SQL_REFERENCE.md");

const FUNCTIONS_HEADING: &str = "\n## 函数参考";

/// TUI `help` 正文：语句与子句，不含函数详情。
pub fn sql_reference_for_tui() -> String {
    match SQL_DOC.find(FUNCTIONS_HEADING) {
        Some(i) => SQL_DOC[..i].to_string(),
        None => SQL_DOC.to_string(),
    }
}
