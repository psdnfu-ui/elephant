//! 预执行推导的运行时提示。

use std::collections::{HashMap, HashSet};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum WriteMergeMode {
    #[default]
    Default,
    OrderedShardConcat,
    GroupKeyMerge,
}

#[derive(Debug, Clone, Default)]
pub struct PipelineHints {
    pub group_by_partial: HashSet<String>,
    pub write_merge: HashMap<String, WriteMergeMode>,
    pub acked_warnings: HashSet<String>,
}

impl PipelineHints {
    pub fn write_merge_mode(&self, input_alias: &str) -> WriteMergeMode {
        self.write_merge
            .get(input_alias)
            .copied()
            .unwrap_or(WriteMergeMode::Default)
    }

    pub fn group_by_defer_merge(&self, alias: &str) -> bool {
        self.group_by_partial.contains(alias)
    }

    pub fn is_warning_acked(&self, code: &str) -> bool {
        self.acked_warnings.contains(code)
    }
}
