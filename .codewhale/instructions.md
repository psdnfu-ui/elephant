# Elephant 项目开发指令

> 版本: v0.15.2

## 项目概述
elephant 是 YAML 驱动的 CSV/Parquet 数据处理流水线，基于 Rust + Arrow 54 + Parquet 54 + Rayon。

## 8 子项目架构
```
elephant-common  → 基础类型 (error / types / FileSet)
elephant-config  → YAML 配置类型与解析 (PipelineConfig / Step / DatasetDef)
elephant-logger  → PipelineLogger trait + Logger 实现
elephant-context → Context / Dataset / ExecutionContext / RuntimeConfig
elephant-storage → DataReader/DataWriter trait + CSV/Parquet IO + 加密 + 远程
elephant-ops     → 16 个操作 (Operation trait + OpRegistry)
elephant-executor → 执行引擎 (executor / engine / hash_shard / memory)
elephant-cli     → CLI 入口 (main.rs / cli.rs / template.rs)
```

## 算子并行模型

### shard → merge 架构
```
read  → shard 输出 N 个 FileSet 分片
中间算子 → 接收 shard, par_iter 并行处理, 透传 shard
collect → merge 上游分片 + 重新分片
write  → merge 所有分片 → 输出最终文件
```

### 并行规则
1. **最小原子**: 算子级别
2. **read**: shard 输出 → FileSet
3. **中间算子**: 接收 shard 元数据 → `rayon::par_iter` 并行
4. **collect**: merge → 排序 → shard
5. **write**: merge all → 输出
6. 算子内部自制并行，不依赖外部调度

## 开发规范

### 编译检查
```sh
cargo check       # 0 error
cargo clippy      # 10 harmless warnings
cargo test        # 31 passed
```

### 添加新操作
1. `elephant-ops/src/operations/` 新建文件
2. 实现 `Operation` trait
3. `mod.rs` 中注册
4. 添加 par_iter 并行处理
5. 添加 YAML 流水线测试
6. `cargo test` 验证

### 版本管理
```sh
./bump-version.sh patch
./commit-release.sh "v0.x.y: description"
```

## 流程与限制

| 文档 | 内容 |
|------|------|
| [workflow.md](workflow.md) | 5 阶段开发流程（DM→开发→测试→审核→发布）与门禁条件 |
| [restrictions.md](restrictions.md) | 架构/流水线/角色三类限制（一票否决项） |
| [config.toml](config.toml) | CodeWhale TUI 项目级配置 |
| [../AGENTS.md](../AGENTS.md) | Cursor 项目入口 |
