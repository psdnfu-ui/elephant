//! 操作模块：定义操作分发和执行。
//!
//! v0.15.1: 激活 Operation trait + OpRegistry，替换 match 分发。
//! 新增 operations/common.rs 提取公共辅助函数。

pub mod cast;
pub mod collect;
pub mod common;
pub mod dedup;
pub mod fill_null;
pub mod filter;
pub mod group_apply;
pub mod group_by;
pub mod join;
pub mod macros;
pub mod read;
pub mod rename;
pub mod sample;
pub mod sort;
pub mod transform;
pub mod transform_explode;
pub mod union;
pub mod with_columns;
pub mod write;

use std::collections::HashMap;

use elephant_interface::config::Step;
use crate::context::Context;
use elephant_interface::error::PipelineError;

// ════════════════════════════════════════════════════════
//  Operation trait — 每个算子实现此 trait
// ════════════════════════════════════════════════════════

/// 算子接口：每个操作类型实现此 trait，由 OpRegistry 统一管理。
pub trait Operation: Send + Sync {
    /// 操作名称（对应 YAML 中的 operation 字段）。
    fn name(&self) -> &'static str;

    /// 执行操作步骤。
    fn execute(&self, step: &Step, ctx: &mut Context) -> Result<(), PipelineError>;
}

// ════════════════════════════════════════════════════════
//  OpRegistry — 算子注册表 + 动态分发
// ════════════════════════════════════════════════════════

/// 算子注册表：持有所有 Operation 实现，按名称查找并执行。
pub struct OpRegistry {
    ops: HashMap<String, Box<dyn Operation>>,
}

impl OpRegistry {
    pub fn new() -> Self {
        Self { ops: HashMap::new() }
    }

    /// 注册一个算子。
    pub fn register(&mut self, op: Box<dyn Operation>) {
        self.ops.insert(op.name().to_string(), op);
    }

    /// 按名称执行算子。
    pub fn execute(&self, name: &str, step: &Step, ctx: &mut Context) -> Result<(), PipelineError> {
        self.ops
            .get(name)
            .ok_or_else(|| PipelineError::UnsupportedOperation(name.into()))?
            .execute(step, ctx)
    }

    /// 获取所有已注册的算子名称。
    pub fn names(&self) -> Vec<&str> {
        self.ops.keys().map(|s| s.as_str()).collect()
    }

    /// 检查是否已注册。
    pub fn contains(&self, name: &str) -> bool {
        self.ops.contains_key(name)
    }
}

impl Default for OpRegistry {
    fn default() -> Self {
        build_registry()
    }
}

// ════════════════════════════════════════════════════════
//  算子注册表构建
// ════════════════════════════════════════════════════════

/// 构建默认算子注册表，注册所有 16 种操作。
pub fn build_registry() -> OpRegistry {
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

// ════════════════════════════════════════════════════════
//  统一分发入口 — 替代原 match 语句
// ════════════════════════════════════════════════════════

/// 执行一个操作步骤（通过注册表分发，保留向后兼容接口）。
pub fn execute_step(step: &Step, ctx: &mut Context) -> Result<(), PipelineError> {
    let registry = build_registry();
    registry.execute(&step.operation, step, ctx)
}

// ════════════════════════════════════════════════════════
//  算子实现 — 桥接 Operation trait 与各模块 execute 函数
// ════════════════════════════════════════════════════════

macro_rules! define_op {
    ($name:ident, $op_str:expr, $mod:ident) => {
        pub struct $name;
        impl Operation for $name {
            fn name(&self) -> &'static str { $op_str }
            fn execute(&self, step: &Step, ctx: &mut Context) -> Result<(), PipelineError> {
                $mod::execute(step, ctx)
            }
        }
    };
}

define_op!(ReadOp, "read", read);
define_op!(CollectOp, "collect", collect);
define_op!(RenameOp, "rename", rename);
define_op!(FilterOp, "filter", filter);
define_op!(SortOp, "sort", sort);
define_op!(GroupByOp, "group_by", group_by);
define_op!(GroupApplyOp, "group_apply", group_apply);
define_op!(JoinOp, "join", join);
define_op!(UnionOp, "union", union);
define_op!(CastOp, "cast", cast);
define_op!(DedupOp, "dedup", dedup);
define_op!(FillNullOp, "fill_null", fill_null);
define_op!(SampleOp, "sample", sample);
define_op!(TransformOp, "transform", transform);
define_op!(WithColumnsOp, "with_columns", with_columns);
define_op!(WriteOp, "write", write);

// ── 公共辅助 re-export ──
pub use common::{resolve_alias, apply_output_columns_lf, apply_output_columns_df};
