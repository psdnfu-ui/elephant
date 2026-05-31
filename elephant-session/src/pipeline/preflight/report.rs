//! 校验报告格式化与用户确认。

use std::io::{self, IsTerminal, Write};

use elephant_common::error::PipelineError;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum IssueLevel {
    Info,
    Warning,
    Error,
}

#[derive(Debug, Clone)]
pub struct ValidationIssue {
    pub level: IssueLevel,
    pub code: String,
    pub scope: String,
    pub step_index: usize,
    pub operation: String,
    pub message: String,
    pub hint: Option<String>,
}

#[derive(Debug, Clone, Default)]
pub struct ValidationReport {
    pub issues: Vec<ValidationIssue>,
}

impl ValidationReport {
    pub fn errors(&self) -> impl Iterator<Item = &ValidationIssue> {
        self.issues
            .iter()
            .filter(|i| i.level == IssueLevel::Error)
    }

    pub fn warnings(&self) -> impl Iterator<Item = &ValidationIssue> {
        self.issues
            .iter()
            .filter(|i| i.level == IssueLevel::Warning)
    }

    pub fn infos(&self) -> impl Iterator<Item = &ValidationIssue> {
        self.issues
            .iter()
            .filter(|i| i.level == IssueLevel::Info)
    }

    pub fn has_errors(&self) -> bool {
        self.issues.iter().any(|i| i.level == IssueLevel::Error)
    }

    pub fn has_warnings(&self) -> bool {
        self.issues.iter().any(|i| i.level == IssueLevel::Warning)
    }

    pub fn warning_codes(&self) -> Vec<String> {
        self.warnings().map(|i| i.code.clone()).collect()
    }

    pub fn format_report(&self) -> String {
        let mut out = String::from("预执行检查报告\n────────────────\n");
        if self.issues.is_empty() {
            out.push_str("✓ 未发现问题，可直接执行\n");
            return out;
        }

        for issue in &self.issues {
            let tag = match issue.level {
                IssueLevel::Error => "ERROR",
                IssueLevel::Warning => "WARNING",
                IssueLevel::Info => "INFO",
            };
            out.push_str(&format!(
                "[{tag}] {} ({}) [{}]\n  {}\n",
                issue.code,
                issue.operation,
                issue.scope,
                issue.message
            ));
            if let Some(ref hint) = issue.hint {
                out.push_str(&format!("  建议: {hint}\n"));
            }
        }

        let n_err = self.issues.iter().filter(|i| i.level == IssueLevel::Error).count();
        let n_warn = self.issues.iter().filter(|i| i.level == IssueLevel::Warning).count();
        let n_info = self.issues.iter().filter(|i| i.level == IssueLevel::Info).count();
        out.push_str(&format!(
            "\n{n_err} error(s), {n_warn} warning(s), {n_info} info\n"
        ));
        out
    }
}

/// 打印报告；若有 Error 返回 Err；若有 Warning 且未 assume_yes 则交互确认。
pub fn handle_report(
    report: &ValidationReport,
    assume_yes: bool,
    dry_run: bool,
) -> Result<bool, PipelineError> {
    let text = report.format_report();
    if dry_run || !report.issues.is_empty() {
        eprintln!("{text}");
    }

    if report.has_errors() {
        return Err(PipelineError::Config(
            "预执行检查失败，请修正 ERROR 后重试".into(),
        ));
    }

    if dry_run {
        return Ok(false);
    }

    if !report.has_warnings() {
        return Ok(true);
    }

    if assume_yes {
        eprintln!("--yes: 已确认警告，继续执行");
        return Ok(true);
    }

    if !io::stdin().is_terminal() {
        return Err(PipelineError::Config(
            "存在 WARNING，非交互模式请使用 --yes 继续执行".into(),
        ));
    }

    eprint!("是否继续执行？[y/N] ");
    io::stderr().flush().ok();
    let mut line = String::new();
    io::stdin()
        .read_line(&mut line)
        .map_err(|e| PipelineError::Config(format!("读取确认输入失败: {e}")))?;
    let ok = matches!(line.trim(), "y" | "Y" | "yes" | "Yes" | "YES");
    if !ok {
        eprintln!("已取消执行");
    }
    Ok(ok)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn format_empty_report() {
        let r = ValidationReport::default();
        assert!(r.format_report().contains("未发现问题"));
    }
}
