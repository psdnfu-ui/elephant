# Elephant 项目限制规范

> 版本: v0.15.0 | 最后更新: 2026-05-30

本文档集中定义架构、SQL 执行、角色工具三类限制。所有 Agent 与 Cursor 规则均以此为准。

---

## A. 架构限制（一票否决）

### 核心原则

子项目 A 依赖子项目 B 的 **trait**，不依赖 B 的 **struct**。

### 禁止项

| 违规 | 说明 |
| ---- | ---- |
| 跨 crate import struct（session 内部除外） | session 外仅依赖 elephant-session；storage 插件边界保留 trait |
| SQL 物化跳过 FileSet | 语句执行须经 physical ops 产出 FileSet |
| `eprintln!` 裸输出 | 必须通过 `ctx.log().info(...)` |
| trait 上 `#[allow(dead_code)]` | trait 接口必须真实可用 |
| 直接调用具体模块函数 | 必须通过 trait 方法调用 |

### 4 子项目接口映射

| 子项目 | 职责 | 对外边界 |
|--------|------|----------|
| elephant-common | FileSet, errors, config IR | 公共库 |
| elephant-storage | I/O 插件 | `DataReader` / `DataWriter` |
| elephant-session | 运行时 | `ElephantSession`, `session.sql()` |
| elephant-cli | sql + remote | CLI → session |

Session 内部模块（physical/runtime/sql）无需跨 crate trait 隔离。

### A.4 SQL 物化

| 层级 | 规则 |
|------|------|
| ElephantSession / DataFrame | 允许 Lazy LogicalPlan |
| SQL 语句边界 | 经 planner 物化为 Table/FileSet |
| CLI | 仅调用 `session.sql()`，CLI 端到端测试覆盖 `elephant sql` |

### 新算子强制流程

1. `elephant-session/src/physical/operations/` 新建文件
2. 实现 `Operation` trait（`ctx: &mut dyn ExecutionContext`）
3. `define_op!` 宏注册到 `mod.rs`
4. `rayon::par_iter` 并行处理分片
5. 添加 SQL 集成测试到 `tests/integration.rs`
6. `cargo test` 全部通过

---

## B. 执行限制

```
read (大小分片) → 中间算子 (1:1 透传) → write (merge)
                 ↘ collect (hash 重分片) → key 依赖算子 → write
```

| 类别 | 算子 | 限制 |
| ---- | ---- | ---- |
| 入口 | read | 严格按大小分片，输出 FileSet；无 hash；**可远程下载** |
| 透传 | filter, cast, rename, transform, sample, fill_null, with_columns | 1:1 继承上游分片粒度；**仅本地 FileSet** |
| 重分片 | collect, union | collect: hash 重分片；union: 流式 concat + re-shard；**仅本地 FileSet** |
| key 依赖 | dedup, sort, join, group_by | **须** collect(shard_by=...) 且 shard_key 对齐 |
| 出口 | write | merge 全部分片 |

### 执行器约束

- `collect` 仅使用 FileSet，不访问 Dataset
- 全部算子单线程线性调度，算子内部自行 par_iter 并行
- 禁止 `par_read` 全表灌入内存

---

## C. 角色工具限制

| 角色 | 可写代码 | 可跑测试 | 可审查 | allowed_tools |
| ---- | -------- | -------- | ------ | ------------- |
| DM (@设计管理) | 否（plan/note） | 否 | 否 | checklist, plan, note, read |
| 开发人员 | 是 | 是 | 否 | write, patch, run_tests |
| 测试人员 | 否（note） | 是 | 否 | note, run_tests |
| 代码审核 | 否 | 否 | 是 | note, review, git_diff |

### 角色不可越权

- DM 不直接修改 Rust 源码
- 开发人员不做最终接口合规裁决
- 测试人员不跳过回归直接发布
- 代码审核发现接口违规 → **一票否决，打回开发人员**

---

## 相关文档

| 文件 | 内容 |
| ---- | ---- |
| [instructions.md](instructions.md) | 架构与开发规范 |
| [workflow.md](workflow.md) | 5 阶段开发流程与门禁 |
| [agents/](agents/) | 各角色 system_prompt |
