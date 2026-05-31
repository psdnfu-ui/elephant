//! 操作模块（Arrow 版本）：定义操作分发和执行。

pub mod conditions;
pub mod cast;
pub mod collect;
pub mod common;
pub mod dedup;
pub mod fill_null;
pub mod filter;
pub mod group_apply;
pub mod group_by;
pub mod join;
pub mod read;
pub mod rename;
pub mod sample;
pub mod sort;
pub mod transform;
pub mod union;
pub mod with_columns;
pub mod write;
pub mod sql;

use std::collections::HashMap;

use elephant_common::error::PipelineError;
use elephant_common::config::Step;
use crate::runtime::ExecutionContext;

/// 注册算子宏。
macro_rules! define_op {
    ($registry:expr, $ty:ty) => {
        $registry.register(Box::new(<$ty>::default()));
    };
}

/// 算子接口。
pub trait Operation: Send + Sync {
    fn name(&self) -> &'static str;
    fn execute(&self, step: &Step, ctx: &mut dyn ExecutionContext) -> Result<(), PipelineError>;
}

/// 算子注册表。
pub struct OpRegistry {
    ops: HashMap<String, Box<dyn Operation>>,
}

impl OpRegistry {
    pub fn new() -> Self { Self { ops: HashMap::new() } }

    pub fn register(&mut self, op: Box<dyn Operation>) {
        self.ops.insert(op.name().to_string(), op);
    }

    pub fn execute(&self, step: &Step, ctx: &mut dyn ExecutionContext) -> Result<(), PipelineError> {
        match self.ops.get(&step.operation) {
            Some(op) => op.execute(step, ctx),
            None => execute_step(step, ctx),
        }
    }
}

impl Default for OpRegistry {
    fn default() -> Self {
        let mut r = Self::new();
        define_op!(r, read::ReadOp);
        define_op!(r, write::WriteOp);
        define_op!(r, filter::FilterOp);
        define_op!(r, sort::SortOp);
        define_op!(r, cast::CastOp);
        define_op!(r, rename::RenameOp);
        define_op!(r, union::UnionOp);
        define_op!(r, join::JoinOp);
        define_op!(r, group_by::GroupByOp);
        define_op!(r, group_apply::GroupApplyOp);
        define_op!(r, collect::CollectOp);
        define_op!(r, dedup::DedupOp);
        define_op!(r, sample::SampleOp);
        define_op!(r, fill_null::FillNullOp);
        define_op!(r, with_columns::WithColumnsOp);
        define_op!(r, transform::TransformOp);
        define_op!(r, sql::SqlOp);
        r
    }
}

/// 直接分发（兼容旧代码）。
pub fn execute_step(step: &Step, ctx: &mut dyn ExecutionContext) -> Result<(), PipelineError> {
    OpRegistry::default().execute(step, ctx)
}
