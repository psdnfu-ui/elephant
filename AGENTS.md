# Elephant (v0.15.2)

YAML 驱动的 CSV/Parquet 数据处理流水线，Rust + Arrow 54 + Parquet 54 + Rayon。

## 8 子项目


| Crate             | 职责                                                                |
| ----------------- | ----------------------------------------------------------------- |
| elephant-common   | error / types / FileSet / encoding                                |
| elephant-config   | PipelineConfig / Step / DatasetDef                                |
| elephant-logger   | PipelineLogger trait                                              |
| elephant-context  | ExecutionContext / RuntimeConfig / Dataset（Context 仅 executor 内部） |
| elephant-storage  | StorageBackend (= IoRegistry) / DataReader·DataWriter / 远程配置      |
| elephant-ops      | 16 算子 (Operation trait)                                           |
| elephant-executor | 执行引擎 / checkpoint                                                 |
| elephant-cli      | CLI 入口                                                            |


## 四条铁律

1. **trait 隔离** — 跨 crate 只 import trait，禁止 import struct
2. **streaming only** — 禁止 lazy/eager，内存恒定
3. **collect 前置** — dedup/sort/join/group_by 必须先 collect + shard_by
4. **远程 IO 仅 read/write** — SFTP/FTP 下载仅在 read、上传仅在 write；其余算子只操作本地 FileSet/temp

## 开发流程

需求 → DM 拆分 → 开发 → 测试 → 代码审核 → DM 验收 → `./bump-version.sh` + `./commit-release.sh`

提交前：`cargo check && cargo clippy && cargo test`

## 详细文档

- [.codewhale/instructions.md](.codewhale/instructions.md) — 架构与开发规范
- [.codewhale/restrictions.md](.codewhale/restrictions.md) — 限制规范（一票否决项）
- [.codewhale/workflow.md](.codewhale/workflow.md) — 5 阶段流程与门禁

