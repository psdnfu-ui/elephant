//! 操作模块：定义操作分发和执行。

pub mod cast;
pub mod collect;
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
pub mod transform_explode;
pub mod union;
pub mod with_columns;
pub mod write;

use elephant_interface::config::Step;
use crate::context::Context;
use elephant_interface::error::PipelineError;

/// 宏：为操作自动生成 Operation trait 实现。
/// 获取默认操作注册表。
#[allow(dead_code)]
pub fn default_registry() -> OpRegistry {
    let mut r = OpRegistry::new();
    r.register(Box::new(ReadOp));
    r.register(Box::new(CollectOp));
    r.register(Box::new(RenameOp));
    r.register(Box::new(FilterOp));
    r.register(Box::new(SortOp));
    r.register(Box::new(GroupByOp));
    r.register(Box::new(GroupApplyOp));
    r.register(Box::new(JoinOp));
    r.register(Box::new(UnionOp));
    r.register(Box::new(CastOp));
    r.register(Box::new(DedupOp));
    r.register(Box::new(FillNullOp));
    r.register(Box::new(SampleOp));
    r.register(Box::new(TransformOp));
    r.register(Box::new(WithColumnsOp));
    r.register(Box::new(WriteOp));
    r
}

/// 执行一个操作步骤（保留原有接口兼容）。
pub fn execute_step(step: &Step, ctx: &mut Context) -> Result<(), PipelineError> {
    let op = step.operation.as_str();
    match op {
        "read" => read::execute(step, ctx),
        "collect" => collect::execute(step, ctx),
        "rename" => rename::execute(step, ctx),
        "filter" => filter::execute(step, ctx),
        "sort" => sort::execute(step, ctx),
        "group_by" => group_by::execute(step, ctx),
        "group_apply" => group_apply::execute(step, ctx),
        "join" => join::execute(step, ctx),
        "union" => union::execute(step, ctx),
        "cast" => cast::execute(step, ctx),
        "dedup" => dedup::execute(step, ctx),
        "fill_null" => fill_null::execute(step, ctx),
        "sample" => sample::execute(step, ctx),
        "transform" => transform::execute(step, ctx),
        "with_columns" => with_columns::execute(step, ctx),
        "write" => write::execute(step, ctx),
        other => Err(PipelineError::UnsupportedOperation(other.into())),
    }?;
    Ok(())
}

// ── 显式 Operation 实现 ──

// ── Operation trait + OpRegistry ──
#[allow(dead_code)]

#[allow(dead_code)]
pub trait Operation: Send + Sync {
    fn name(&self) -> &'static str;
    fn execute(&self, step: &Step, ctx: &mut Context) -> Result<(), PipelineError>;
}

#[allow(dead_code)]
pub struct OpRegistry {
    ops: std::collections::HashMap<String, Box<dyn Operation>>,
}

#[allow(dead_code)]
impl OpRegistry {
    pub fn new() -> Self {
        Self { ops: std::collections::HashMap::new() }
    }

    pub fn register(&mut self, op: Box<dyn Operation>) {
        self.ops.insert(op.name().to_string(), op);
    }

    pub fn execute(&self, name: &str, step: &Step, ctx: &mut Context) -> Result<(), PipelineError> {
        self.ops
            .get(name)
            .ok_or_else(|| PipelineError::UnsupportedOperation(name.into()))?
            .execute(step, ctx)
    }

    pub fn names(&self) -> Vec<String> {
        self.ops.keys().cloned().collect()
    }
}

// ── 操作实现 ──
#[allow(dead_code)]

pub struct ReadOp;
impl Operation for ReadOp {
    fn name(&self) -> &'static str { "read" }
    fn execute(&self, step: &Step, ctx: &mut Context) -> Result<(), PipelineError> {
        read::execute(step, ctx)
    }
}

pub struct CollectOp;
impl Operation for CollectOp {
    fn name(&self) -> &'static str { "collect" }
    fn execute(&self, step: &Step, ctx: &mut Context) -> Result<(), PipelineError> {
        collect::execute(step, ctx)
    }
}

pub struct RenameOp;
impl Operation for RenameOp {
    fn name(&self) -> &'static str { "rename" }
    fn execute(&self, step: &Step, ctx: &mut Context) -> Result<(), PipelineError> {
        rename::execute(step, ctx)
    }
}

pub struct FilterOp;
impl Operation for FilterOp {
    fn name(&self) -> &'static str { "filter" }
    fn execute(&self, step: &Step, ctx: &mut Context) -> Result<(), PipelineError> {
        filter::execute(step, ctx)
    }
}

pub struct SortOp;
impl Operation for SortOp {
    fn name(&self) -> &'static str { "sort" }
    fn execute(&self, step: &Step, ctx: &mut Context) -> Result<(), PipelineError> {
        sort::execute(step, ctx)
    }
}

pub struct GroupByOp;
impl Operation for GroupByOp {
    fn name(&self) -> &'static str { "group_by" }
    fn execute(&self, step: &Step, ctx: &mut Context) -> Result<(), PipelineError> {
        group_by::execute(step, ctx)
    }
}

pub struct GroupApplyOp;
impl Operation for GroupApplyOp {
    fn name(&self) -> &'static str { "group_apply" }
    fn execute(&self, step: &Step, ctx: &mut Context) -> Result<(), PipelineError> {
        group_apply::execute(step, ctx)
    }
}

pub struct JoinOp;
impl Operation for JoinOp {
    fn name(&self) -> &'static str { "join" }
    fn execute(&self, step: &Step, ctx: &mut Context) -> Result<(), PipelineError> {
        join::execute(step, ctx)
    }
}

pub struct UnionOp;
impl Operation for UnionOp {
    fn name(&self) -> &'static str { "union" }
    fn execute(&self, step: &Step, ctx: &mut Context) -> Result<(), PipelineError> {
        union::execute(step, ctx)
    }
}

pub struct CastOp;
impl Operation for CastOp {
    fn name(&self) -> &'static str { "cast" }
    fn execute(&self, step: &Step, ctx: &mut Context) -> Result<(), PipelineError> {
        cast::execute(step, ctx)
    }
}

pub struct DedupOp;
impl Operation for DedupOp {
    fn name(&self) -> &'static str { "dedup" }
    fn execute(&self, step: &Step, ctx: &mut Context) -> Result<(), PipelineError> {
        dedup::execute(step, ctx)
    }
}

pub struct FillNullOp;
impl Operation for FillNullOp {
    fn name(&self) -> &'static str { "fill_null" }
    fn execute(&self, step: &Step, ctx: &mut Context) -> Result<(), PipelineError> {
        fill_null::execute(step, ctx)
    }
}

pub struct SampleOp;
impl Operation for SampleOp {
    fn name(&self) -> &'static str { "sample" }
    fn execute(&self, step: &Step, ctx: &mut Context) -> Result<(), PipelineError> {
        sample::execute(step, ctx)
    }
}

pub struct TransformOp;
impl Operation for TransformOp {
    fn name(&self) -> &'static str { "transform" }
    fn execute(&self, step: &Step, ctx: &mut Context) -> Result<(), PipelineError> {
        transform::execute(step, ctx)
    }
}

pub struct WithColumnsOp;
impl Operation for WithColumnsOp {
    fn name(&self) -> &'static str { "with_columns" }
    fn execute(&self, step: &Step, ctx: &mut Context) -> Result<(), PipelineError> {
        with_columns::execute(step, ctx)
    }
}

pub struct WriteOp;
impl Operation for WriteOp {
    fn name(&self) -> &'static str { "write" }
    fn execute(&self, step: &Step, ctx: &mut Context) -> Result<(), PipelineError> {
        write::execute(step, ctx)
    }
}
