# Elephant 项目限制规范

> 版本: v0.15.3 | 最后更新: 2026-05-30

本文档集中定义架构、流水线执行、角色工具三类限制。所有 Agent 与 Cursor 规则均以此为准。

---

## A. 架构限制（一票否决）

### 核心原则

子项目 A 依赖子项目 B 的 **trait**，不依赖 B 的 **struct**。

### 禁止项


| 违规                            | 说明                                               |
| ----------------------------- | ------------------------------------------------ |
| 跨 crate import struct         | 只 import trait（如 `ExecutionContext`，非 `Context`） |
| lazy / eager 模式               | 仅 streaming，内存恒定                                 |
| `eprintln!` 裸输出               | 必须通过 `ctx.log().info(...)`                       |
| trait 上 `#[allow(dead_code)]` | trait 接口必须真实可用                                   |
| 直接调用具体模块函数                    | 必须通过 trait 方法调用                                  |


### 8 子项目接口映射


| 子项目               | 对外 trait           | 实现 struct（仅本 crate 内）              |
| ----------------- | ------------------ | ---------------------------------- |
| elephant-common   | —                  | error / types / FileSet / encoding |
| elephant-config   | 公共类型               | PipelineConfig, Step, DatasetDef   |
| elephant-logger   | `PipelineLogger`   | Logger                             |
| elephant-context  | `ExecutionContext` | Context, Dataset                   |
| elephant-storage  | `StorageBackend`   | CsvStorage, RemoteStorage          |
| elephant-ops      | `Operation`        | 16 operators (define_op!)          |
| elephant-executor | `PipelineRunner`   | run_pipeline, checkpoint           |
| elephant-cli      | —（编排层）             | CLI 组装 trait 实现                    |


### 新算子强制流程

1. `elephant-ops/src/operations/` 新建文件
2. 实现 `Operation` trait（`ctx: &mut dyn ExecutionContext`）
3. `define_op!` 宏注册到 `mod.rs`
4. `rayon::par_iter` 并行处理分片
5. 添加 YAML 流水线测试到 `tests/pipelines/`
6. `cargo test` 全部通过

---

## B. 流水线执行限制

```
read (大小分片) → 中间算子 (1:1 透传) → write (merge)
                 ↘ collect (hash 重分片) → key 依赖算子 → write
```


| 类别     | 算子                                                               | 限制                            |
| ------ | ---------------------------------------------------------------- | ----------------------------- |
| 入口     | read                                                             | 严格按大小分片，输出 FileSet；无 hash；**可远程下载** |
| 透传     | filter, cast, rename, transform, sample, fill_null, with_columns | 1:1 继承上游分片粒度；**仅本地 FileSet** |
| 重分片    | collect, union                                                   | collect: hash 重分片；union: 流式 concat + re-shard；**仅本地 FileSet** |
| key 依赖（预执行 WARNING） | dedup, sort, join, group_by                         | **须** `collect(shard_by=...)` 且 shard_key 对齐；未确认 WARNING 不执行 |
| 推荐 collect | group_apply                                                    | 预执行 WARNING，非铁律 |
| 出口     | write                                                            | merge 全部分片；sort→write 分片序 concat；group_by→write 二次 key merge |


### 执行器约束

- **预执行校验**：`run` 前静态分析 alias DAG；ERROR 阻断；WARNING 须 `-y`/`--yes` 或交互确认
- `--dry-run`：仅预执行校验 + 打印报告，不执行
- `collect` 仅使用 FileSet，不访问 Dataset
- 全部算子单线程线性调度，算子内部自行 par_iter 并行
- 执行器只做顺序调度 + checkpoint，不做跨算子并行
- checkpoint resume 仅恢复 FileSet，禁止 `par_read` 全表灌入 Dataset

---

## C. 角色工具限制


| 角色         | 可写代码         | 可跑测试 | 可审查 | allowed_tools               |
| ---------- | ------------ | ---- | --- | --------------------------- |
| DM (@设计管理) | 否（plan/note） | 否    | 否   | checklist, plan, note, read |
| 开发人员       | 是            | 是    | 否   | write, patch, run_tests     |
| 测试人员       | 否（note）      | 是    | 否   | note, run_tests             |
| 代码审核       | 否            | 否    | 是   | note, review, git_diff      |


### 角色不可越权

- DM 不直接修改 Rust 源码
- 开发人员不做最终接口合规裁决
- 测试人员不跳过回归直接发布
- 代码审核发现接口违规 → **一票否决，打回开发人员**

---

## 相关文档


| 文件                                 | 内容                |
| ---------------------------------- | ----------------- |
| [instructions.md](instructions.md) | 架构与开发规范           |
| [workflow.md](workflow.md)         | 5 阶段开发流程与门禁       |
| [agents/](agents/)                 | 各角色 system_prompt |


