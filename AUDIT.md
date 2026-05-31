# 代码审计报告

## 一、操作类型（16 种）


| 操作           | 文件               | 处理模式                                  | output_columns |
| ------------ | ---------------- | ------------------------------------- | -------------- |
| read         | read.rs          | 窗口化流式读取 → 分片                          | —              |
| collect      | collect.rs       | 收集多目录 → 窗口化流式 → shard_by hash 分片      | ✗              |
| filter       | filter.rs        | shard_process 线性逐片                    | ✗              |
| dedup        | dedup.rs         | shard_process 线性逐片                    | ✗              |
| sample       | sample.rs        | shard_process 线性逐片                    | ✗              |
| sort         | sort.rs          | shard_process 线性逐片                    | ✗              |
| cast         | cast.rs          | shard_process 线性逐片                    | ✗              |
| rename       | rename.rs        | shard_process 线性逐片                    | ✗              |
| fill_null    | fill_null.rs     | 直通存根                                  | ✗              |
| with_columns | with_columns.rs  | 直通存根                                  | ✗              |
| group_by     | group_by.rs      | 直通存根                                  | ✗              |
| group_apply  | group_apply.rs   | 直通存根                                  | ✗              |
| transform    | transform/mod.rs | 线性逐片 → apply_transforms → 单文件 Parquet | ✅              |
| union        | union.rs         | 纵向合并 → write_shards_sized             | ✗              |
| join         | join.rs          | hash join → write_shards_sized        | ✗              |
| write        | write.rs         | 合并 FileSet → CSV/Parquet 输出           | ✗              |


## 二、Transform 动作（12 种 + 多动作管道）


| 动作            | 模块               | 说明                |
| ------------- | ---------------- | ----------------- |
| md5           | actions.rs       | MD5 哈希            |
| sha256        | actions.rs       | SHA256 哈希         |
| uppercase     | actions.rs       | 大写                |
| lowercase     | actions.rs       | 小写                |
| trim          | actions.rs       | 去空格               |
| replace       | actions.rs       | 正则替换              |
| substring     | actions.rs       | 子串                |
| concat        | actions.rs       | 多列拼接              |
| format        | actions.rs       | 模板替换              |
| split         | actions.rs       | 按分隔符拆分            |
| explode       | explode.rs       | 按分隔符拆多行           |
| regex_extract | regex_extract.rs | 捕获组提取多列           |
| regex_replace | regex_replace.rs | 正则替换（$1/${name}）  |
| regex_explode | regex_explode.rs | 正则全匹配行展开          |
| json_extract  | json.rs          | JSONPath 提取        |
| json_explode  | json.rs          | JSON 数组行展开         |
| xml_extract   | xml.rs           | XPath 提取           |
| xml_explode   | xml.rs           | XPath 节点行展开        |
| 多动作管道         | pipeline.rs      | transforms[] 顺序执行 |


## 三、Transform 模块结构

```
elephant-ops/src/operations/transform/
├── mod.rs           — TransformOp 入口 + execute
├── compile.rs       — TransformDef → CompiledTransform 编译
├── pipeline.rs      — apply_transforms 管道编排
├── apply.rs         — apply_one_transform 单列变换
├── actions.rs       — apply_action 12 种原子动作
├── regex_extract.rs — apply_regex_extract 捕获组提取
└── explode.rs       — apply_explode 多行拆分
```

## 四、执行架构


| 特性                | 说明                                             |
| ----------------- | ---------------------------------------------- |
| 线性处理              | 全部算子单线程逐片处理，无并行                                |
| 无二次分片             | transform 1:1 单文件输出；shard_process 逐片写单 Parquet |
| 流式读取              | read/collect 窗口化流式，O(窗口大小) 内存                  |
| output_columns    | transform 接入，apply_output_columns 过滤           |
| add_source_column | collect 接入，标记 _source_file                     |
| shard_by          | collect 接入，hash 分片                             |
| 断点续跑              | checkpoint 机制，resume 跳过已完成步骤                   |
| 编码处理              | elephant-common::encoding 统一编码转换               |


## 五、Crate 清单


| Crate             | 版本     | 职责                                           |
| ----------------- | ------ | -------------------------------------------- |
| elephant (root)   | 0.15.0 | workspace root                               |
| elephant-common   | 0.15.0 | 基础类型：error / types / FileSet / encoding      |
| elephant-config   | 0.15.0 | YAML 配置解析：PipelineConfig / Step / DatasetDef |
| elephant-logger   | 0.15.0 | PipelineLogger trait + Logger 实现             |
| elephant-context  | 0.15.0 | 运行时上下文：Context / Dataset / RuntimeConfig     |
| elephant-storage  | 0.15.0 | DataReader/DataWriter + CSV/Parquet IO       |
| elephant-ops      | 0.15.0 | 16 个操作实现                                     |
| elephant-executor | 0.15.0 | 执行引擎：executor / checkpoint / hash_shard      |
| elephant-cli      | 0.15.0 | CLI 入口 + 模板                                  |


## 六、总体评价

代码结构清晰，16 个算子职责分明，transform 已拆分为 7 个子模块。全部算子单线程线性执行，无并行竞争风险。