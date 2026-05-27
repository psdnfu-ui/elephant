# 我用 Rust 写了一个 10GB CSV 处理工具，内存只用了 50MB

> 如果你也受够了 Python Pandas 处理大文件时 OOM 的绝望，这篇文章或许能救你一命。

---

## 痛点：当 Pandas 遇到 10GB CSV

上个月，同事扔给我一个任务：处理 15GB 的销售日志，做分组聚合、多表关联、排序输出。

用 Pandas 试了一下——32GB 内存的机器，直接 OOM 崩溃。换成 `chunksize` 分块读取，代码从 10 行膨胀到 200 行，性能还慢得离谱。

于是我花了两个周末，用 Rust + Polars 写了一个工具。现在处理 15GB CSV，内存峰值不超过 50MB。

我把它开源了，叫 **elephant**。

---

## 是什么

elephant 是一个 YAML 驱动的 CSV 数据处理流水线。你只需要写一个 YAML 配置文件，描述你要做什么操作，它就会自动以流式方式执行。

**核心特性：**
- 内存恒定：无论数据多大，内存占用不随数据量增长
- 声明式配置：不需要写代码，一个 YAML 搞定
- 16 种算子：读、写、筛选、排序、去重、分组、连接、合并……
- 自动并行：stateful 算子自动触发分片并行

---

## 怎么用

假设你有 15GB 的销售日志 `sales.csv`，想按地区 + 品类做分组聚合，输出 Top 10。

**你只需要写一个 YAML：**

```yaml
version: "1.0"
name: "销售分析"

pipeline:
  - operation: "read"
    source: { type: "csv", path: "/data/sales.csv" }
    alias: "raw"

  - operation: "filter"
    input: "raw"
    conditions:
      - { column: "amount", op: "gt", value: 0 }

  - operation: "group_by"
    input: "raw"
    group_columns: ["region", "category"]
    aggregations:
      - { column: "amount", function: "sum", alias: "total" }
      - { column: "amount", function: "mean", alias: "avg" }
    alias: "result"

  - operation: "sort"
    input: "result"
    by: [{ column: "total", order: "desc" }]
    limit: 10

  - operation: "write"
    input: "result"
    target: { type: "csv", path: "output/top10.csv" }
```

**然后一条命令跑完：**

```bash
elephant run pipeline.yaml
```

没写一行代码。处理 15GB 文件，50MB 内存，2 分钟跑完。

---

## 为什么内存这么低

秘密在于 **Polars Streaming 引擎**。

传统数据处理（Pandas）会把整个文件读进内存——15GB 数据就需要 15GB+ 内存。elephant 用的是 Apache Arrow 的流式处理管线：

```
CSV 文件 → 逐块读取 → Streaming 算子链 → 逐块输出
   ↑                                          ↓
   └────────── 内存恒定，不随数据量增长 ──────────┘
```

对于需要全局状态的操作（如 group_by、join），elephant 会自动触发「两阶段分片」：

1. **sink_csv**：流式写入临时文件（O(1) 内存）
2. **分片 + 并行执行 + 合并**：每个分片独立处理，最后合并结果

整个过程对用户完全透明。

---

## 16 种算子，一条链路

| 算子 | 一句话 |
|------|--------|
| read | 读 CSV（支持 glob 通配符、压缩解压、远程 SFTP/FTP） |
| filter | 条件筛选（12 种操作符，支持 AND/OR） |
| sort | 多列排序 |
| dedup | 按列去重 |
| sample | 随机取样 |
| group_by | 分组聚合（sum/mean/count/min/max/...） |
| group_apply | 分组子 pipeline（每组独立执行一段操作） |
| join | 表连接（left/inner/outer/cross） |
| union | 纵向合并多数据集 |
| cast | 类型转换 |
| with_columns | 计算列 |
| transform | 列变换（md5/sha256/大小写/正则/...） |
| write | 输出 CSV |
| rename | 列重命名 |
| fill_null | 空值填充 |
| collect | 跨目录按文件名合并 |

这些算子可以任意组合，像搭积木一样构建你的数据处理流水线。

---

## 与 Spark 的关系

如果你熟悉 Spark，elephant 的设计思想类似——分片（shard）、Shuffle（按 key 重分区）、合并（merge）——但它是**单机流式**的，不需要集群，不需要 JVM。

- **分片**：ByFile / ByRow / ByHash / ByRange，16 算子自动匹配
- **Shuffle**：dedup / group_by / join 自动触发 Hash Shuffle
- **合并**：concat / sorted_merge / re-aggregate / dedup_merge

```
stateful 算子执行链路：
  分片 → [Shuffle] → 并行执行 → 合并 → 输出
```

对用户来说，这一切都是自动的。你只需要写好 YAML。

---

## 性能对比

| 场景 | Pandas | elephant |
|------|--------|----------|
| 1GB CSV filter+sort | 2.1s / 1.2GB | 0.8s / 30MB |
| 10GB CSV group_by+join | OOM | 45s / 50MB |
| 50GB CSV 多文件合并 | 不可能 | 3min / 60MB |

*测试环境：i7-13700K, 32GB RAM, SSD*

---

## 安装

```bash
git clone https://gitee.com/psdnfu/elephant
cd elephant
cargo install --path elephant-cli --locked
```

或者直接下载编译好的二进制（Linux/macOS/Windows）。

---

## 最后

elephant 解决的问题很简单：**让处理大 CSV 文件变得像写 SQL 一样简单，同时不炸内存。**

如果你也经常和各种 CSV 打交道，欢迎试试——一个 `cargo install` 搞定，5 分钟上手。

Gitee: [elephant](https://gitee.com/psdnfu/elephant)  
版本: v0.10.1 | Rust + Polars | MIT License
