# elephant 开发流程规范（仅 Streaming 模式）
版本：v0.15.1

## 1. 项目约束（强制）
- 仅支持 streaming 流式执行模式
- 禁止任何 lazy/eager 模式代码
- 内存必须恒定，不随数据量膨胀

## 2. 项目 7 子项目架构（接口化）

子项目之间通过 trait（接口）通信，不直接依赖具体实现。

| # | 子项目 | 对外接口（trait） | 职责 |
|---|--------|-------------------|------|
| 1 | **elephant-context (容器)** | `ExecutionContext` | Dataset 存储/查找、运行时配置、共享状态 |
| 2 | **elephant-executor (执行器)** | `PipelineRunner` | 流水线编排、checkpoint、dry-run、多任务调度 |
| 3 | **elephant-ops (算子)** | `Operation` | 16 种数据操作（filter/sort/join/group_by 等） |
| 4 | **elephant-logger (日志)** | `PipelineLogger` | 日志输出、级别过滤、JSON 步骤追踪 |
| 5 | **elephant-storage** | `StorageBackend` | CSV 读写、压缩解压、远程传输、加密 |
| 6 | **elephant-cli (入口)** | —（编排层） | CLI 参数解析、命令路由、用户交互 |
| 7 | **elephant-config** | 公共类型定义 | YAML 配置解析、Step/DatasetDef/条件规则 |

```
接口层（trait）          实现层（impl）
─────────────────────    ─────────────────────
ExecutionContext    ←──  Context
PipelineRunner      ←──  run_pipeline / run_multi_task
Operation           ←──  16 operators (define_op! 宏)
PipelineLogger      ←──  Logger
StorageBackend      ←──  CsvStorage / RemoteStorage
PipelineConfig      ←──  ConfigParser
```

**核心原则**：子项目 A 依赖子项目 B 的 **trait**，不依赖 B 的 **struct**。测试用 mock trait 对象替换真实实现。

## 3. 角色清单
- 设计管理：需求分析、按子项目拆分任务、版本管理
- 开发人员：按子项目实现功能、流式改造、代码编写
- 测试人员：按子项目验证功能、流式验证、兼容性验证
- 代码审核：按子项目审查代码规范、架构、流式安全性

## 4. 开发流程（固定）
1. 用户提出需求
2. 设计管理拆分任务 → @开发人员
3. 开发人员实现 → 回复：开发完成
4. 设计管理 → @测试人员 测试
5. 测试通过 → @代码审核 审查
6. 审核通过 → 设计管理最终验收
7. 验收通过 → Git 提交 + 版本升级

## 5. 版本规则
- 架构/核心引擎：v0.x.0
- 功能/优化：v0.x.y
- 必须同步：Cargo.toml、所有角色配置、本文档

## 6. 交付标准
- 代码可编译、无 warning
- 流式处理、内存可控
- 子项目间通过 trait 通信，无直接依赖具体类型
- 原有功能不退化
- 文档与版本同步

## 7. 当前核心开发目标
- 流式分片（Shard）
- 流式 Shuffle 重分区
- 流式合并（Merge）
- 全链路自动执行
- 子项目接口化迁移（逐步替换具体依赖为 trait 依赖）
