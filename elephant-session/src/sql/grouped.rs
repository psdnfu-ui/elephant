//! GroupBy 链式 API。

use elephant_common::config::AggregationDef;
use elephant_common::error::PipelineError;

use super::dataframe::DataFrame;
use super::plan::LogicalPlan;
use crate::session::SessionRef;
use std::sync::Arc;

/// group_by 后的聚合视图。
pub struct GroupedDataFrame {
    input: Arc<LogicalPlan>,
    keys: Vec<String>,
    session: SessionRef,
}

impl GroupedDataFrame {
    pub(crate) fn new(input: Arc<LogicalPlan>, keys: Vec<String>, session: SessionRef) -> Self {
        Self {
            input,
            keys,
            session,
        }
    }

    pub fn count(self) -> Result<DataFrame, PipelineError> {
        let key = self
            .keys
            .first()
            .cloned()
            .unwrap_or_else(|| "*".into());
        self.agg(vec![AggregationDef {
            column: key,
            function: "count".into(),
            alias: "count".into(),
            quantile: None,
        }])
    }

    pub fn agg(self, aggregations: Vec<AggregationDef>) -> Result<DataFrame, PipelineError> {
        Ok(DataFrame::new(
            LogicalPlan::GroupBy {
                input: self.input,
                keys: self.keys,
                aggregations,
            },
            self.session,
        ))
    }
}
