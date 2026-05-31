//! TUI 命令历史（readline 模型）。

const MAX_HISTORY: usize = 200;

#[derive(Debug, Clone, Default)]
pub struct CommandHistory {
    entries: Vec<String>,
    browse_index: Option<usize>,
    draft: String,
}

impl CommandHistory {
    pub fn push_executed(&mut self, cmd: String) {
        if self.entries.last().map(|s| s.as_str()) != Some(cmd.as_str()) {
            self.entries.push(cmd);
            if self.entries.len() > MAX_HISTORY {
                let excess = self.entries.len() - MAX_HISTORY;
                self.entries.drain(0..excess);
            }
        }
        self.browse_index = None;
        self.draft.clear();
    }

    /// 上一条历史；光标在首行时调用。
    pub fn browse_up(&mut self, current_text: &str) -> Option<String> {
        if self.entries.is_empty() {
            return None;
        }
        match self.browse_index {
            None => {
                self.draft = current_text.to_string();
                let idx = self.entries.len() - 1;
                self.browse_index = Some(idx);
                Some(self.entries[idx].clone())
            }
            Some(0) => Some(self.entries[0].clone()),
            Some(i) => {
                let idx = i - 1;
                self.browse_index = Some(idx);
                Some(self.entries[idx].clone())
            }
        }
    }

    /// 下一条历史；光标在末行时调用。
    pub fn browse_down(&mut self, _current_text: &str) -> Option<String> {
        match self.browse_index {
            None => None,
            Some(i) if i + 1 < self.entries.len() => {
                let idx = i + 1;
                self.browse_index = Some(idx);
                Some(self.entries[idx].clone())
            }
            Some(_) => {
                self.browse_index = None;
                Some(self.draft.clone())
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn push_dedupes_consecutive() {
        let mut h = CommandHistory::default();
        h.push_executed("SELECT 1".into());
        h.push_executed("SELECT 1".into());
        assert_eq!(h.entries.len(), 1);
    }

    #[test]
    fn browse_up_and_down_with_draft() {
        let mut h = CommandHistory::default();
        h.push_executed("first".into());
        h.push_executed("second".into());

        assert_eq!(h.browse_up("draft text").as_deref(), Some("second"));
        assert_eq!(h.browse_up("ignored").as_deref(), Some("first"));
        assert_eq!(h.browse_down("ignored").as_deref(), Some("second"));
        assert_eq!(h.browse_down("ignored").as_deref(), Some("draft text"));
        assert!(h.browse_index.is_none());
    }

    #[test]
    fn browse_up_empty_returns_none() {
        let mut h = CommandHistory::default();
        assert!(h.browse_up("x").is_none());
    }

    #[test]
    fn truncates_at_max_history() {
        let mut h = CommandHistory::default();
        for i in 0..MAX_HISTORY + 5 {
            h.push_executed(format!("cmd{i}"));
        }
        assert_eq!(h.entries.len(), MAX_HISTORY);
        assert_eq!(h.entries.first().map(|s| s.as_str()), Some("cmd5"));
    }
}
