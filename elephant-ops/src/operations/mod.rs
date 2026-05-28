//! 操作模块（Arrow 版本）：定义操作分发和执行。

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

use std::collections::HashMap;

use elephant_common::error::PipelineError;
use elephant_config::config::Step;
use elephant_context::Context;

/// 算子接口。
pub trait Operation: Send + Sync {
    fn name(&self) -> &'static str;
    fn execute(&self, step: &Step, ctx: &mut Context) -> Result<(), PipelineError>;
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

    pub fn execute(&self, step: &Step, ctx: &mut Context) -> Result<(), PipelineError> {
        match self.ops.get(&step.operation) {
            Some(op) => op.execute(step, ctx),
            None => {
                // Fallback: dispatch to module functions
                execute_step(step, ctx)
            }
        }
    }
}

impl Default for OpRegistry {
    fn default() -> Self {
        let mut r = Self::new();
        r.register(Box::new(read::ReadOp));
        r.register(Box::new(write::WriteOp));
        r.register(Box::new(filter::FilterOp));
        r.register(Box::new(sort::SortOp));
        r.register(Box::new(cast::CastOp));
        r.register(Box::new(rename::RenameOp));
        r.register(Box::new(union::UnionOp));
        r.register(Box::new(join::JoinOp));
        r.register(Box::new(group_by::GroupByOp));
        r.register(Box::new(group_apply::GroupApplyOp));
        r.register(Box::new(collect::CollectOp));
        r.register(Box::new(dedup::DedupOp));
        r.register(Box::new(sample::SampleOp));
        r.register(Box::new(fill_null::FillNullOp));
        r.register(Box::new(with_columns::WithColumnsOp));
        r.register(Box::new(transform::TransformOp));
        r
    }
}

/// 直接分发（兼容旧代码）。
pub fn execute_step(step: &Step, ctx: &mut Context) -> Result<(), PipelineError> {
    OpRegistry::default().execute(step, ctx)
}
