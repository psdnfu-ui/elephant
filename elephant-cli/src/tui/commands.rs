//! TUI 内置元命令与执行键判定。

use std::path::Path;

use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use elephant_session::cache::StageCache;
use elephant_session::ElephantSession;

use super::functions::functions_help_for_tui;
use super::help::sql_help;
use crate::sql_cmd::format_sql_result;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MetaCommand {
    Help,
    ShowTables,
    ShowFunctions,
    DropTable(String),
    CleanCache,
}

pub fn is_execute_key(key: KeyEvent) -> bool {
    matches!(key.code, KeyCode::F(5))
        || matches!(key.code, KeyCode::Char('g') | KeyCode::Char('G'))
            && key.modifiers.contains(KeyModifiers::CONTROL)
        || matches!(key.code, KeyCode::Enter)
            && key.modifiers.contains(KeyModifiers::CONTROL)
}

pub fn parse_meta_command(input: &str) -> Option<MetaCommand> {
    let s = input.trim();
    let lower = s.to_ascii_lowercase();
    match lower.as_str() {
        "help" => Some(MetaCommand::Help),
        "show tables" => Some(MetaCommand::ShowTables),
        "show function" | "show functions" => Some(MetaCommand::ShowFunctions),
        "clean cache" => Some(MetaCommand::CleanCache),
        _ if lower.starts_with("drop table ") => {
            let name = s["drop table ".len()..].trim();
            if name.is_empty() || name.contains(char::is_whitespace) {
                None
            } else {
                Some(MetaCommand::DropTable(name.to_string()))
            }
        }
        _ => None,
    }
}

pub fn run_meta(cmd: MetaCommand, workspace: &Path) -> String {
    match cmd {
        MetaCommand::Help => sql_help(),
        MetaCommand::ShowTables => show_tables(workspace),
        MetaCommand::ShowFunctions => functions_help_for_tui(),
        MetaCommand::DropTable(name) => drop_table(workspace, &name),
        MetaCommand::CleanCache => clean_cache(workspace),
    }
}

fn show_tables(workspace: &Path) -> String {
    let ws = workspace.display();
    match ElephantSession::builder()
        .app_name("elephant")
        .workspace(workspace)
        .build()
    {
        Ok(session) => match session.sql("SHOW TABLES") {
            Ok(result) => {
                let mut out = format!("Tables in {ws}:\n");
                match result {
                    elephant_session::SqlResult::Tables(tables) => {
                        if tables.is_empty() {
                            out.push_str("  (empty)\n");
                        } else {
                            for t in tables {
                                out.push_str(&format!("  {t}\n"));
                            }
                        }
                    }
                    _ => out.push_str(&format_sql_result(result)),
                }
                out
            }
            Err(e) => format!("ERROR: {e}\n"),
        },
        Err(e) => format!("ERROR: {e}\n"),
    }
}

fn drop_table(workspace: &Path, name: &str) -> String {
    match ElephantSession::builder()
        .app_name("elephant")
        .workspace(workspace)
        .build()
    {
        Ok(session) => match session.sql(&format!("DROP TABLE {name}")) {
            Ok(result) => format_sql_result(result),
            Err(e) => format!("ERROR: {e}\n"),
        },
        Err(e) => format!("ERROR: {e}\n"),
    }
}

fn clean_cache(workspace: &Path) -> String {
    let cache = StageCache::new(workspace);
    let root = cache.root();
    match cache.clear_all() {
        Ok((dirs, bytes)) => {
            if dirs == 0 && bytes == 0 {
                format!("Cache already empty\n")
            } else {
                format!(
                    "Cache cleared: {} ({dirs} dirs, ~{} MB)\n",
                    root.display(),
                    bytes / 1_048_576
                )
            }
        }
        Err(e) => format!("ERROR: {e}\n"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_help_and_show_tables() {
        assert_eq!(parse_meta_command("help"), Some(MetaCommand::Help));
        assert_eq!(parse_meta_command("HELP"), Some(MetaCommand::Help));
        assert_eq!(parse_meta_command("  help  "), Some(MetaCommand::Help));
        assert_eq!(
            parse_meta_command("show tables"),
            Some(MetaCommand::ShowTables)
        );
        assert_eq!(
            parse_meta_command("SHOW TABLES"),
            Some(MetaCommand::ShowTables)
        );
    }

    #[test]
    fn parse_show_function() {
        assert_eq!(
            parse_meta_command("show function"),
            Some(MetaCommand::ShowFunctions)
        );
        assert_eq!(
            parse_meta_command("SHOW FUNCTIONS"),
            Some(MetaCommand::ShowFunctions)
        );
    }

    #[test]
    fn show_functions_help_content() {
        let dir = tempfile::tempdir().expect("tempdir");
        let out = run_meta(MetaCommand::ShowFunctions, dir.path());
        assert!(out.contains("upper("), "out: {out}");
        assert!(out.contains("count("), "out: {out}");
    }

    #[test]
    fn help_sql_reference_content() {
        let dir = tempfile::tempdir().expect("tempdir");
        let out = run_meta(MetaCommand::Help, dir.path());
        for needle in [
            "TABLESAMPLE",
            "UNION",
            "CREATE TABLE",
            "INSERT OVERWRITE",
            "DROP TABLE",
            "elephant.shuffle.partitions",
            "show function",
        ] {
            assert!(out.contains(needle), "missing {needle}, out: {out}");
        }
        assert!(
            !out.contains("upper("),
            "help should not embed function details: {out}"
        );
    }

    #[test]
    fn parse_drop_table_and_clean_cache() {
        assert_eq!(
            parse_meta_command("drop table orders"),
            Some(MetaCommand::DropTable("orders".into()))
        );
        assert!(parse_meta_command("drop table").is_none());
        assert!(parse_meta_command("drop table ").is_none());
        assert_eq!(
            parse_meta_command("clean cache"),
            Some(MetaCommand::CleanCache)
        );
        assert!(parse_meta_command("SELECT 1").is_none());
    }

    #[test]
    fn is_execute_key_cases() {
        assert!(is_execute_key(KeyEvent::new(
            KeyCode::F(5),
            KeyModifiers::NONE
        )));
        assert!(is_execute_key(KeyEvent::new(
            KeyCode::Char('g'),
            KeyModifiers::CONTROL
        )));
        assert!(is_execute_key(KeyEvent::new(
            KeyCode::Enter,
            KeyModifiers::CONTROL
        )));
        assert!(!is_execute_key(KeyEvent::new(
            KeyCode::Enter,
            KeyModifiers::NONE
        )));
    }

    #[test]
    fn show_tables_empty_workspace() {
        let dir = tempfile::tempdir().expect("tempdir");
        let out = run_meta(MetaCommand::ShowTables, dir.path());
        assert!(out.contains("(empty)"), "out: {out}");
    }

    #[test]
    fn clean_cache_empty() {
        let dir = tempfile::tempdir().expect("tempdir");
        let out = run_meta(MetaCommand::CleanCache, dir.path());
        assert!(out.contains("already empty") || out.contains("Cache cleared"), "out: {out}");
    }
}
