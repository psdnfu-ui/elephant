//! TUI SQL 帮助文档。

use super::sql_reference::sql_reference_for_tui;

const TUI_HEADER: &str = "\
Elephant SQL 帮助
=================

TUI 快捷键
  F5 / Ctrl+G  执行输入（终端无法识别 Ctrl+Enter）
  Enter        换行
  ↑ / ↓        命令历史（光标在首/末行）
  Alt+↑/↓      滚动输出（逐行）
  Alt+PgUp/Dn  滚动输出（整页）
  Alt+Home/End 输出顶部/底部
  鼠标滚轮     滚动输出
  Ctrl+L       清空输出
  q / Ctrl+C   退出

内置命令（F5 执行）
  help                显示本帮助
  show tables         列出工作区已注册表
  show function       转换函数与分组/聚合函数参考（F5 执行）
  drop table <name>   删除指定表（catalog + 分片目录）
  clean cache         清空 SQL 阶段缓存（workspace/cache/）

";

pub fn sql_help() -> String {
    format!("{TUI_HEADER}{}", sql_reference_for_tui())
}
