//! TUI SQL 函数帮助（内容来自仓库根目录 `SQL_REFERENCE.md`）。

const SQL_DOC: &str = include_str!("../../../SQL_REFERENCE.md");

const FUNCTIONS_HEADING: &str = "\n## 函数参考";
const EXAMPLES_HEADING: &str = "\n## SQL 示例";

/// TUI `show function` 正文：函数参考章节。
pub fn functions_help_for_tui() -> String {
    let start = SQL_DOC
        .find(FUNCTIONS_HEADING)
        .map(|i| i + 1) // 保留 `## 函数参考` 行
        .unwrap_or(0);
    let rest = &SQL_DOC[start..];
    let end = rest
        .find(EXAMPLES_HEADING)
        .unwrap_or(rest.len());
    format!(
        "Elephant SQL 函数参考\n=====================\n\n{}",
        rest[..end].trim()
    )
}
