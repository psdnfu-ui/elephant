---
name: elephant
description: Build and run YAML-driven CSV data processing pipelines using elephant CLI. Use when the user needs to read, filter, deduplicate, sort, group, join, transform, or write CSV data with declarative pipeline configs.
---

# Elephant — Arrow 数据处理流水线引擎（v0.15.0）

`elephant` 是 YAML 驱动的 CSV/Parquet 数据处理流水线，基于 Rust + Arrow 54 + Parquet 54 + Rayon。

## 项目结构（8 子项目）

```
elephant-common  → 基础类型 (error / types / FileSet)
elephant-config  → YAML 配置类型与解析
elephant-logger  → PipelineLogger + Logger
elephant-context → Context / Dataset / ExecutionContext
elephant-storage → CSV/Parquet I/O + 加密 + 远程
elephant-ops     → 16 个操作 (Operation trait + OpRegistry)
elephant-executor → 执行引擎
elephant-cli     → CLI 入口
```

## 子命令

```sh
elephant run <YAML_FILE>              # 运行流水线
elephant run <YAML_FILE> --dry-run    # 仅验证配置
elephant create                       # 生成样例 pipeline.yaml
elephant create -t remote             # 生成远程数据源模板
elephant create --list                # 列出所有模板
elephant help                         # 查看 YAML 配置参考
elephant remote add ...               # 管理远程连接
```

## 16 种操作

| 操作 | 状态 | 说明 |
|------|------|------|
| read | ✅ | CSV/Parquet 读取 |
| write | ✅ | CSV/Parquet 输出 |
| filter | ✅ | 条件筛选 (8 操作符) |
| sort | ✅ | 排序 |
| dedup | ✅ | 按列去重 |
| sample | ✅ | 随机取样 |
| cast | ✅ | 类型转换 |
| rename | ✅ | 列重命名 |
| union | ✅ | 纵向合并 |
| fill_null | 🔶 | 空值填充 (存根) |
| with_columns | 🔶 | 计算列 (存根) |
| transform | 🔶 | 列变换 (存根) |
| group_by | 🔶 | 分组聚合 (存根) |
| group_apply | 🔶 | 分组子 pipeline (存根) |
| join | 🔶 | 表连接 (存根) |
| collect | 🔶 | 跨目录合并 (存根) |

## 开发命令

```sh
cargo check       # 编译检查
cargo test        # 运行 31 个测试
cargo clippy      # 代码检查 (10 个无害警告)
cargo build       # 构建
```

## 添加新操作

1. 在 `elephant-ops/src/operations/` 新建文件
2. 实现 `Operation` trait（`name()` + `execute()`）
3. 在 `mod.rs` 的 `OpRegistry::default()` 中注册
4. 在 `elephant-ops/Cargo.toml` 添加依赖
5. 添加测试
