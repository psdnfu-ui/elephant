# Elephant 项目开发流程

> 版本: v0.16.1 | 最后更新: 2026-05-31 | 角色数量: 4

完整限制见 [restrictions.md](restrictions.md)。

---

## 流程总览

```mermaid
flowchart TD
  req[需求输入] --> dmAnalyze[DM 分析拆分]
  dmAnalyze --> devImpl[开发人员实现]
  devImpl --> testVerify[测试人员验证]
  testVerify -->|未通过| devImpl
  testVerify --> reviewCheck[代码审核]
  reviewCheck -->|接口违规| devImpl
  reviewCheck -->|通过| dmAccept[DM 验收发布]
  dmAccept --> release[版本同步 + commit-release]
```

```
需求输入 → DM 设计管理 → 开发人员 → 测试人员 → 代码审核 → DM 验收 → 发布
  │            │            │          │          │          │         │
  │          拆分任务     实现功能    验证功能   接口审查   版本同步   合并主分支
  │          分配角色     单元测试    回归测试   合规检查   更新文档   打标签
  └──────────────────────────────────────────────────────────────────┘
```

## 角色定义

| 角色 | Agent | 核心职责 |
|------|-------|----------|
| 设计管理 (DM) | `@dm` / `@设计管理` | 需求分析、任务拆分、角色分配、版本管理、最终验收 |
| 开发人员 | `@开发人员` | 按 trait 接口实现功能，仅依赖 trait 不依赖 struct |
| 测试人员 | `@测试人员` | 功能验证、接口隔离测试、回归测试、mock 测试 |
| 代码审核 | `@代码审核` | 接口合规审查、4 子项目检查清单、一票否决违规 |

---

## 第一阶段：需求到任务 (DM)

### 输入条件

- 用户需求描述（功能 / bug / 架构变更）
- 当前版本与 [version.yaml](../version.yaml) 一致

### 输出物

- 任务清单（按 4 子项目边界拆分）
- 角色分配与任务下发文档

### 通过标准

- 每个任务明确涉及 crate、trait、验收命令
- 已评估 YAML/CLI 兼容性影响

### 打回条件

- 任务跨多个 crate 且无接口边界
- 未说明是否需要版本变更

### 1.1 需求分析

```
需求描述 → 涉及子项目 → 接口影响 → 任务拆分 → 角色分配
```

**关键问题：**
- 涉及哪几个子项目？
- 需要新增/修改哪些 trait 方法？
- 是否影响现有 YAML 流水线兼容性？
- 是否需要版本变更（minor / patch）？

### 1.2 任务拆分原则

按子项目边界拆分，每个任务独立可测：

| 子项目 | 典型任务粒度 |
|--------|-------------|
| elephant-common | 扩展错误类型 / 基础类型 / FileSet |
| elephant-common | 新增配置类型 / 字段 |
| elephant-session | 日志格式 / 输出目标 |
| elephant-session | ExecutionContext trait 新增方法 |
| elephant-storage | 新存储后端 / 格式支持 |
| elephant-session | 新算子 / 算子增强 |
| elephant-session | 编排逻辑 / checkpoint / 调度 |
| elephant-cli | CLI 参数 / 命令 |

### 1.3 任务下发格式

```
@开发人员 实现 [elephant-xxx] - [功能描述]
- 接口：xxx trait 新增方法
- 依赖 trait：ExecutionContext / PipelineLogger / ...
- 约束：仅依赖 trait，不依赖具体类型
- 验收：cargo test -p elephant-xxx 全部通过
```

---

## 第二阶段：实现 (开发人员)

### 输入条件

- DM 下发的任务文档
- 已阅读 [instructions.md](instructions.md) 与 [restrictions.md](restrictions.md)

### 输出物

- 实现代码 + 单元/YAML 测试
- `cargo check && cargo clippy && cargo test` 通过

### 通过标准

- trait 隔离，无 struct 跨 crate 依赖
- 仅 streaming，无 lazy/eager

### 打回条件

- 编译失败或测试未通过
- 使用 `eprintln!` 或直接 import struct

### 2.1 开发前检查

- [ ] 确认任务涉及的子项目和 trait 边界
- [ ] 阅读 `.codewhale/instructions.md` 开发规范
- [ ] 确认当前版本号与 `Cargo.toml` / `version.yaml` 一致

### 2.2 编码规范

```
✅ elephant-session 依赖 ExecutionContext trait
✅ elephant-session 依赖 Operation trait
✅ 使用 define_op! 宏注册新算子
✅ 日志通过 ctx.log() 而非 eprintln!
❌ 跨子项目直接 import struct
❌ 引入 lazy/eager 模式（仅 streaming）
```

### 2.3 提交前检查

```sh
cargo check       # 0 error
cargo clippy      # 无新增 warning
cargo test        # 全部通过
```

---

## 第三阶段：测试 (测试人员)

### 输入条件

- 开发人员完成的实现与测试结果

### 输出物

- 测试报告（通过 / 未通过 + 详情）

### 通过标准

- 单子项目 + 全量回归测试通过
- mock trait 隔离验证通过

### 打回条件

- 任何测试失败或接口隔离违规

### 3.1 测试策略

| 子项目 | 测试方式 | 命令 |
|--------|----------|------|
| elephant-common | 单元测试 | `cargo test -p elephant-common` |
| elephant-common | 单元测试 | `cargo test -p elephant-common` |
| elephant-session | mock trait 对象 | `cargo test -p elephant-session` |
| elephant-session | mock ExecutionContext | `cargo test -p elephant-session` |
| elephant-session | mock Operation + Context | `cargo test -p elephant-session` |
| elephant-storage | 真实文件 + mock | `cargo test -p elephant-storage` |
| elephant-session | 拦截输出验证 | `cargo test -p elephant-session` |
| elephant-cli | 集成测试 | `cargo test -p elephant-cli` |
| 回归 | 全量 | `cargo test` |

### 3.2 接口隔离测试原则

- 测试算子时注入 mock `ExecutionContext`，不创建真实 `Context`
- 测试执行器时注入 mock `Operation`，不加载真实算子
- 验证跨子项目通信仅通过 trait

### 3.3 回复模板

```
✅ 测试通过：[elephant-xxx] N passed / 0 failed
❌ 测试未通过：[elephant-xxx] 失败项 + 接口违反详情
```

---

## 第四阶段：审查 (代码审核)

### 输入条件

- 测试人员通过的测试报告

### 输出物

- 审核结论（通过 / 建议 / 接口违规）

### 通过标准

- 4 子项目检查清单全部满足
- 无接口违规（一票否决项）

### 打回条件

- 任何接口违规 → 打回开发人员，重新走测试+审核

### 4.1 审查清单

#### 接口合规（一票否决）

- [ ] 无跨子项目直接 import struct
- [ ] 无直接调用具体模块函数
- [ ] 无 `#[allow(dead_code)]` 在 trait 上

#### 各子项目检查

- [ ] **elephant-common**: 基础类型稳定，无破坏性变更
- [ ] **elephant-common**: 类型定义完整，纯数据无行为
- [ ] **elephant-session**: PipelineLogger 调用规范
- [ ] **elephant-session**: ExecutionContext trait 接口完整
- [ ] **elephant-storage**: StorageBackend trait 清晰
- [ ] **elephant-session**: Operation trait 实现正确，define_op! 注册
- [ ] **elephant-session**: PipelineRunner 仅依赖 trait
- [ ] **elephant-cli**: 组装 trait 实现，不依赖 struct

### 4.2 回复模板

```
✅ 审核通过 — 无接口违规
⚠️ 审核建议 — [elephant-xxx] 问题 + 修改建议
❌ 接口违规 — [elephant-xxx] 违规详情（一票否决，打回修改）
```

---

## 第五阶段：验收与发布 (DM)

### 输入条件

- 代码审核通过
- 全量测试通过

### 输出物

- 版本同步后的发布 commit + tag

### 通过标准

- 6 项验收标准全部满足（见 5.1）
- `./bump-version.sh` 已同步所有目标文件

### 打回条件

- 版本号未同步或破坏 YAML/CLI 兼容性

### 5.1 验收标准

1. **功能**: 需求覆盖完整
2. **流式**: 仅 streaming，无 lazy/eager
3. **接口**: 子项目间通过 trait 通信，无直接具体类型依赖
4. **测试**: `cargo test` 全部通过
5. **兼容**: 不破坏原有 YAML/CLI
6. **版本**: 所有版本号已同步

### 5.2 版本同步检查清单

当版本变更时，必须同步以下文件：

```
□ Cargo.toml                          (workspace version)
□ version.yaml                        (项目版本)
□ elephant-cli/Cargo.toml             (依赖版本)
□ elephant-common/Cargo.toml
□ elephant-common/Cargo.toml
□ elephant-session/Cargo.toml
□ elephant-session/Cargo.toml
□ elephant-session/Cargo.toml
□ elephant-session/Cargo.toml
□ elephant-storage/Cargo.toml
□ .codewhale/agents/dm.yaml           (version 字段)
□ .codewhale/agents/developer.yaml
□ .codewhale/agents/reviewer.yaml
□ .codewhale/agents/tester.yaml
□ .codewhale/instructions.md
□ .codewhale/workflow.md              (本文件)
□ .codewhale/restrictions.md
□ AGENTS.md
□ .cursor/rules/*.mdc
```

运行 `./bump-version.sh patch` 可自动同步大部分文件。

### 5.3 发布命令

```sh
# 1. 更新版本
./bump-version.sh patch    # 或 minor

# 2. 最终验证
cargo check && cargo clippy && cargo test

# 3. 提交并打标签
./commit-release.sh "v0.x.y: 变更描述"
```

---

## 快速参考

### 角色调用

```
@设计管理 分析需求：支持 Parquet 写入
@开发人员 实现 elephant-storage - Parquet writer
@测试人员 验证 elephant-storage Parquet 读写
@代码审核 审查 elephant-storage 接口合规
```

### 常用命令

```sh
cargo check                              # 编译检查
cargo clippy                             # lint 检查
cargo test                               # 全量测试
cargo test -p elephant-session               # 单子项目测试
cargo test --test integration            # 集成测试
./bump-version.sh patch                  # 版本号自增
```

### 文件索引

| 文件 | 用途 |
|------|------|
| `.codewhale/instructions.md` | 开发规范与架构说明 |
| `.codewhale/restrictions.md` | 集中式限制规范 |
| `.codewhale/workflow.md` | 本文件，开发流程 |
| `.codewhale/config.toml` | CodeWhale TUI 项目配置 |
| `.codewhale/agents/dm.yaml` | DM 角色定义 |
| `.codewhale/agents/developer.yaml` | 开发人员角色定义 |
| `.codewhale/agents/tester.yaml` | 测试人员角色定义 |
| `.codewhale/agents/reviewer.yaml` | 代码审核角色定义 |
| `AGENTS.md` | Cursor 项目入口 |
| `.cursor/rules/*.mdc` | Cursor 精简规则 |
