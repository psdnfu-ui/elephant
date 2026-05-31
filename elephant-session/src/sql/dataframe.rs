//! DataFrame — Lazy 视图，Action 时物化。

use std::sync::Arc;

use elephant_common::error::PipelineError;
use elephant_common::FileSet;

use super::grouped::GroupedDataFrame;
use elephant_common::config::ConditionRule;
use super::plan::{JoinType, LogicalPlan};
use super::writer::DataFrameWriter;
use crate::session::SessionRef;

/// Lazy DataFrame（对齐 Spark DataFrame）。
#[derive(Clone)]
pub struct DataFrame {
    plan: LogicalPlan,
    pub(crate) session: SessionRef,
}

impl std::fmt::Debug for DataFrame {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DataFrame").field("plan", &self.plan).finish()
    }
}

impl DataFrame {
    pub(crate) fn new(plan: LogicalPlan, session: SessionRef) -> Self {
        Self { plan, session }
    }

    pub fn plan(&self) -> &LogicalPlan {
        &self.plan
    }

    pub fn filter(&self, column: &str, op: &str, value: serde_yaml::Value) -> Result<Self, PipelineError> {
        Ok(Self {
            plan: LogicalPlan::Filter {
                input: Arc::new(self.plan.clone()),
                conditions: vec![ConditionRule {
                    column: column.into(),
                    op: op.into(),
                    value,
                }],
            },
            session: self.session.clone(),
        })
    }

    pub fn select(&self, columns: &[&str]) -> Result<Self, PipelineError> {
        Ok(Self {
            plan: LogicalPlan::Project {
                input: Arc::new(self.plan.clone()),
                columns: Some(columns.iter().map(|c| (*c).to_string()).collect()),
            },
            session: self.session.clone(),
        })
    }

    pub fn limit(&self, n: usize) -> Result<Self, PipelineError> {
        Ok(Self {
            plan: LogicalPlan::Limit {
                input: Arc::new(self.plan.clone()),
                n,
            },
            session: self.session.clone(),
        })
    }

    pub fn join(
        &self,
        other: &DataFrame,
        keys: &[&str],
        how: JoinType,
    ) -> Result<Self, PipelineError> {
        Ok(Self {
            plan: LogicalPlan::Join {
                left: Arc::new(self.plan.clone()),
                right: Arc::new(other.plan.clone()),
                on: keys.iter().map(|k| (*k).to_string()).collect(),
                how,
            },
            session: self.session.clone(),
        })
    }

    pub fn group_by(&self, keys: &[&str]) -> GroupedDataFrame {
        GroupedDataFrame::new(
            Arc::new(self.plan.clone()),
            keys.iter().map(|k| (*k).to_string()).collect(),
            self.session.clone(),
        )
    }

    pub fn union(&self, other: &DataFrame) -> Result<Self, PipelineError> {
        Ok(Self {
            plan: LogicalPlan::Union {
                inputs: vec![
                    Arc::new(self.plan.clone()),
                    Arc::new(other.plan.clone()),
                ],
            },
            session: self.session.clone(),
        })
    }

    pub fn order_by(&self, columns: &[&str]) -> Result<Self, PipelineError> {
        Ok(Self {
            plan: LogicalPlan::Sort {
                input: Arc::new(self.plan.clone()),
                by: columns.iter().map(|c| (*c).to_string()).collect(),
                limit: None,
            },
            session: self.session.clone(),
        })
    }

    pub fn distinct(&self) -> Result<Self, PipelineError> {
        Ok(Self {
            plan: LogicalPlan::Distinct {
                input: Arc::new(self.plan.clone()),
            },
            session: self.session.clone(),
        })
    }

    pub fn write(&self) -> DataFrameWriter<'_> {
        DataFrameWriter::new(self)
    }

    /// 物化为 FileSet 分片。
    pub fn collect_file_set(&self) -> Result<FileSet, PipelineError> {
        self.session.materialize_plan(&self.plan)
    }

    /// 物化并返回 CLI 预览数据（LIMIT 时含内存 batches）。
    pub fn collect_preview(&self) -> Result<super::QueryPreview, PipelineError> {
        self.session.collect_preview(&self.plan)
    }

    /// 注册为 Session 内命名表。
    pub fn create_or_replace_temp_view(&self, name: &str) -> Result<(), PipelineError> {
        self.session.register_table(name, self.clone(), false)?;
        Ok(())
    }
}
