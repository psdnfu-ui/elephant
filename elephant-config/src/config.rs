//! YAML 语义定义结构体。
//!
//! 定义管道配置的完整类型系统，支持：
//! - 全局 schema 和数据集预声明
//! - 11 种操作类型
//! - 条件逻辑组合
//! - 三种执行模式配置
//! - 大文件优化配置（临时目录、低内存模式、线程控制）

use serde::Deserialize;
use std::collections::HashMap;

/// 管道顶层配置。
#[derive(Debug, Deserialize)]
#[allow(dead_code)]
pub struct PipelineConfig {
    /// 语义版本号（如 "1.0"）。
    pub version: String,

    /// 管道名称（可选）。
    #[serde(default)]
    pub name: Option<String>,

    /// 管道描述（可选）。
    #[serde(default)]
    pub description: Option<String>,

    /// 全局 schema 定义表（可选）。key → { 列名: 类型名 }。
    #[serde(default)]
    pub schemas: Option<HashMap<String, SchemaDef>>,

    /// 预声明数据集（可选）。
    #[serde(default)]
    pub datasets: Option<HashMap<String, DatasetDef>>,

    /// 操作步骤列表（单 pipeline 模式）。
    #[serde(default)]
    pub pipeline: Vec<Step>,

    /// 多任务列表（多任务模式，与 pipeline 互斥）。
    /// 每个任务有自己的 pipeline，任务间可以通过名称引用彼此的输出。
    #[serde(default)]
    pub tasks: Option<Vec<TaskConfig>>,

    /// 执行配置（可选，默认惰性执行）。
    #[serde(default)]
    pub execution: ExecutionConfig,
}

/// 列名 → 类型名的映射。
pub type SchemaDef = HashMap<String, String>;

/// 预声明数据集定义。
#[derive(Debug, Deserialize, Clone)]
#[allow(dead_code)]
pub struct DatasetDef {
    /// 数据源类型，目前仅支持 "csv"。
    #[serde(rename = "type")]
    pub source_type: String,

    /// 文件路径。
    pub path: String,

    /// 引用全局 schema 名称。
    #[serde(default)]
    pub schema: Option<String>,

    /// 内联 schema 定义（与 schema 二选一）。
    #[serde(default)]
    pub schema_inline: Option<SchemaDef>,

    /// CSV 是否有表头（默认 true）。
    #[serde(default = "default_true")]
    pub has_header: bool,

    /// 分隔符（默认 ","）。
    #[serde(default = "default_comma")]
    pub separator: String,

    /// 是否使用 glob 模式匹配多个文件（默认 false）。
    #[serde(default)]
    pub glob: bool,

    /// 是否对齐不同文件的列（缺失列填充 null，默认 false）。
    #[serde(default)]
    pub align_columns: bool,

    /// 压缩/归档格式（tar / tar.gz / tgz / zip / zstd / tar.zst）。
    /// 指定后自动解压，配合 glob 读取归档内所有 CSV。
    #[serde(default)]
    pub compression: Option<String>,

    /// 从文件路径提取元数据作为列。
    #[serde(default)]
    pub path_columns: Option<PathColumnsConfig>,

    /// 手动指定列名（用于 has_header: false 的 CSV）。
    #[serde(default)]
    pub column_names: Option<Vec<String>>,
}

/// 执行配置。
#[derive(Debug, Deserialize)]
#[allow(dead_code)]
pub struct ExecutionConfig {
    /// 全局 CSV 表头开关（默认 true）。
    #[serde(default = "default_true")]
    pub csv_has_header: bool,

    /// 低内存模式（默认 false）。50GB+ 大文件建议开启。
    #[serde(default)]
    pub low_memory: bool,

    /// 并行线程数（默认全部核心）。大文件可降低避免 OOM。
    #[serde(default)]
    pub n_threads: Option<usize>,

    /// CSV 读取块大小（行数，默认 50000）。
    /// 大文件建议 250000~1000000，减少 IO 次数。
    #[serde(default = "default_50000")]
    pub read_chunk_size: usize,

    /// 日志文件路径（可选，不设置则不写日志）。
    #[serde(default)]
    pub log_file: Option<String>,

    /// 日志级别："debug" | "info" | "warn"（默认 "info"）。
    #[serde(default = "default_log_level")]
    pub log_level: String,

    /// 每步中间结果写入临时文件，减少内存占用（默认 false）。
    /// 开启后每个操作步骤的结果会物化到临时 CSV，后续步骤从磁盘读取。
    /// 管道结束后自动清理所有临时文件。
    #[serde(default)]
    pub use_temp_files: bool,

    /// 低内存模式: "auto" | "strict"（strict 限制 100MB）。
    #[serde(default)]
    pub low_memory_mode: Option<String>,

    /// 手动指定分片大小（MB，默认 16MB）。
    #[serde(default)]
    pub shard_size_mb: Option<usize>,

    /// 流式读取模式（默认 false）。开启后 CSV 边读边写 shard，不加载全量到内存。
    /// 适合 10GB+ 大文件。
    #[serde(default)]
    pub streaming_read: bool,

    /// 断点续跑：跳过已完成步骤（默认 false）。
    /// 启用后每个步骤完成后写入 .checkpoint，下次运行自动跳过。
    #[serde(default)]
    pub resume: bool,

    /// 工作区目录（存储所有中间结果 Parquet 分片 + checkpoint）。
    /// 默认 `./.workspace/`。建议设置为高速 SSD 路径。
    /// 启用 resume 后此目录不会被清理（用于断点恢复）。
    #[serde(default)]
    pub workspace: Option<String>,

    /// 处理窗口系数（默认 4.0）。窗口大小 = shard_size_mb × window_coefficient。
    /// read 算子按窗口批量读取数据并分片，内存占用 = O(窗口大小)。
    /// - 系数越大窗口越大，IO 次数越少，内存占用越高
    /// - 推荐范围 2.0 ~ 8.0
    #[serde(default = "default_window_coefficient")]
    pub window_coefficient: f64,
}

fn default_window_coefficient() -> f64 { 4.0 }

/// 管道中的一个操作步骤。
#[derive(Debug, Deserialize)]
pub struct Step {
    /// 操作类型名。
    pub operation: String,

    /// 步骤标识（可选，用于日志/调试）。
    #[serde(default)]
    pub id: Option<String>,

    /// 步骤描述（可选）。
    #[serde(default)]
    pub description: Option<String>,

    /// 输入数据集名（可选，不填则取上一步输出）。
    #[serde(default)]
    pub input: Option<String>,

    /// 输出别名（可选，不填则自动生成）。
    #[serde(default)]
    pub alias: Option<String>,

    // ── 各操作特有字段 ──
    /// 数据源定义（read 操作）。
    #[serde(default)]
    pub source: Option<SourceDef>,

    /// 条件规则列表（filter 操作，简单模式，默认 AND 逻辑）。
    #[serde(default)]
    pub conditions: Option<Vec<ConditionRule>>,

    /// 条件逻辑：and | or（filter 操作，与 conditions 搭配）。
    #[serde(default)]
    pub logic: Option<String>,

    /// 排序列定义（sort 操作）。
    #[serde(default)]
    pub by: Option<Vec<SortBy>>,

    /// 排序后的行数限制（sort 操作）。
    #[serde(default)]
    pub limit: Option<usize>,

    /// 去重字段（dedup 操作）。
    #[serde(default)]
    pub subset: Option<Vec<String>>,

    /// 去重保留策略：first | last（dedup 操作，默认 first）。
    #[serde(default = "default_keep")]
    pub keep: String,

    /// 去重方法：auto | direct | sort | bucket（dedup 操作，默认 auto）。
    #[serde(default)]
    pub dedup_method: Option<String>,

    /// 分组聚合方法：default | streaming（group_by 操作）。
    #[serde(default)]
    pub group_method: Option<String>,

    /// 分组 apply 方法：partition | bucket（group_apply 操作）。
    #[serde(default)]
    pub ga_method: Option<String>,

    /// 分桶数量（bucket 模式，默认 256）。
    #[serde(default)]
    pub bucket_count: Option<usize>,

    /// 分组列（group_by 操作）。
    #[serde(default)]
    pub group_columns: Option<Vec<String>>,

    /// 聚合函数定义（group_by 操作）。
    #[serde(default)]
    pub aggregations: Option<Vec<AggregationDef>>,

    /// 左表（join 操作，可选，不填取上一步输出）。
    #[serde(default)]
    pub left: Option<String>,

    /// 右表（join 操作）。
    #[serde(default)]
    pub right: Option<SourceOrRef>,

    /// 连接类型（join 操作）。
    #[serde(default)]
    pub how: Option<String>,

    /// 等值连接键（join 操作，左右键同名）。
    #[serde(default)]
    pub on: Option<Vec<String>>,

    /// 左表连接键（join 操作，与 right_on 搭配）。
    #[serde(default)]
    pub left_on: Option<Vec<String>>,

    /// 右表连接键（join 操作，与 left_on 搭配）。
    #[serde(default)]
    pub right_on: Option<Vec<String>>,

    /// 右表重复列的后缀（join 操作，默认 "_right"）。
    #[serde(default)]
    pub suffix: Option<String>,

    /// 多个输入数据集（union 操作）。
    #[serde(default)]
    pub inputs: Option<Vec<String>>,

    /// 追加的数据源/数据集（union 操作）。
    #[serde(default)]
    pub with: Option<SourceOrRef>,

    /// 类型转换映射（cast 操作）。
    #[serde(default)]
    pub columns: Option<HashMap<String, String>>,

    /// 严格模式（cast 操作）。
    #[serde(default)]
    pub strict: Option<bool>,

    /// 输出目标（write 操作）。
    #[serde(default)]
    pub target: Option<TargetDef>,

    /// 输入列筛选：算子执行前只保留这些列（列裁剪下推，其余列丢弃）。
    #[serde(default)]
    pub input_columns: Option<Vec<String>>,

    /// 输出列筛选：算子执行后只保留这些列（其余列丢弃，不影响算子内部逻辑）。
    #[serde(default)]
    pub output_columns: Option<Vec<String>>,

    /// 输出列类型转换（write 操作，写入前自动 cast）。
    /// 例: `amount: "f64"`, `id: "str"`
    #[serde(default)]
    pub output_types: Option<HashMap<String, String>>,

    /// 表达式定义（with_columns 操作）。
    #[serde(default)]
    pub expressions: Option<Vec<ExpressionDef>>,

    /// 列变换定义（transform 操作）。
    #[serde(default)]
    pub transforms: Option<Vec<TransformDef>>,

    /// 随机取样行数（sample 操作，与 fraction 二选一）。
    #[serde(default)]
    pub n: Option<usize>,

    /// 随机取样比例（sample 操作，取值范围 0.0~1.0）。
    #[serde(default)]
    pub fraction: Option<f64>,

    /// 随机种子（sample 操作，相同种子产生相同结果）。
    #[serde(default)]
    pub seed: Option<u64>,

    /// 是否可重复取样（sample 操作，默认 false）。
    #[serde(default)]
    pub with_replacement: Option<bool>,

    /// 是否打乱结果（sample 操作，默认 false）。
    #[serde(default)]
    pub shuffle: Option<bool>,

    /// 子 pipeline 步骤（group_apply 操作）。
    /// YAML 中可使用 `pipeline:` 或 `sub_pipeline:`。
    #[serde(default, alias = "pipeline")]
    pub sub_pipeline: Option<Vec<Step>>,

    /// 是否并行处理分组（group_apply 操作，默认 false）。
    #[serde(default)]
    pub parallel: Option<bool>,

    /// 最大并发分组数（group_apply 操作，配合 parallel 使用）。
    #[serde(default)]
    pub max_concurrency: Option<usize>,

    /// 错误处理策略（group_apply 操作，"skip" | "abort"，默认 abort）。
    #[serde(default)]
    pub on_error: Option<String>,

    /// 引用预声明数据集名称（read 操作 shortcut，与 source 互斥）。
    #[serde(default)]
    pub dataset: Option<String>,

    /// 目录数据集名称列表（collect 操作）。
    #[serde(default)]
    pub directories: Option<Vec<String>>,

    /// 是否添加 _source_file 列记录来源文件名（collect 操作，默认 true）。
    #[serde(default = "default_true")]
    pub add_source_column: bool,

    /// 流式输出（write 操作，默认 false）。
    #[serde(default)]
    pub streaming: bool,

    /// 幂等写入：目标文件存在则跳过。
    #[serde(default)]
    pub skip_existing: Option<bool>,

    /// 列重命名映射（rename 操作）。
    #[serde(default)]
    pub rename_map: Option<std::collections::HashMap<String, String>>,

    /// 按列指定填充值（fill_null 操作）。
    #[serde(default)]
    pub fill_values: Option<std::collections::HashMap<String, serde_yaml::Value>>,

    /// 全局填充值（fill_null 操作，与 fill_values 互斥）。
    #[serde(default)]
    pub fill_value: Option<serde_yaml::Value>,

    /// 填充策略：value | forward | backward | zero | min | max | mean（fill_null 操作，默认 value）。
    #[serde(default)]
    #[allow(dead_code)]
    pub fill_strategy: Option<String>,

    /// 算子并行度：同时处理的分片文件数（v0.13.0）。
    #[serde(default)]
    pub threads: Option<usize>,

    /// collect 重新分片字段（v0.13.0）。
    #[serde(default)]
    pub shard_by: Option<Vec<String>>,
}

/// 数据源定义。
#[derive(Debug, Deserialize, Clone)]
#[allow(dead_code)]
pub struct SourceDef {
    /// 数据源类型（"csv"）。
    #[serde(rename = "type")]
    pub source_type: String,

    /// 文件路径。
    pub path: String,

    /// 是否有表头。
    #[serde(default = "default_true")]
    pub has_header: bool,

    /// 分隔符。
    #[serde(default = "default_comma")]
    pub separator: String,

    /// 内联 schema 定义。
    #[serde(default)]
    pub schema: Option<SchemaDef>,

    /// 引用全局 schema 名称。
    #[serde(default)]
    pub schema_ref: Option<String>,

    /// 手动指定列名（用于无表头 CSV）。
    #[serde(default)]
    pub column_names: Option<Vec<String>>,

    /// 远程连接名称（引用 remote 子命令配置的 SFTP/FTP 连接）。
    #[serde(default)]
    pub remote: Option<String>,

    /// 远程文件路径（与 remote 配合使用，替代本地 path）。
    #[serde(default)]
    pub remote_path: Option<String>,

    /// SQL 查询 / 表名（mysql 数据源模式）。
    #[serde(default)]
    pub query: Option<String>,

    /// 是否使用 glob 模式匹配多个文件（默认 false）。
    #[serde(default)]
    pub glob: bool,

    /// 是否对齐不同文件的列（缺失列填充 null，默认 false）。
    #[serde(default)]
    pub align_columns: bool,

    /// 压缩/归档格式（tar / tar.gz / tgz / zip / zstd / tar.zst）。
    #[serde(default)]
    pub compression: Option<String>,

    /// 从文件路径提取元数据作为列。
    #[serde(default)]
    pub path_columns: Option<PathColumnsConfig>,
}

/// 筛选条件规则。
#[derive(Debug, Deserialize, Clone)]
pub struct ConditionRule {
    /// 列名。
    pub column: String,

    /// 操作符：eq | neq | gt | gte | lt | lte | between | isin | contains | startswith | endswith | regex。
    pub op: String,

    /// 比较值（serde_yaml::Value 可表示字符串、数字、布尔、序列、null）。
    pub value: serde_yaml::Value,
}

/// 排序列定义。
#[derive(Debug, Deserialize, Clone)]
pub struct SortBy {
    /// 列名。
    pub column: String,

    /// 排序方向：asc | desc（默认 asc）。
    #[serde(default = "default_asc")]
    pub order: String,
}

/// 聚合函数定义。
#[derive(Debug, Deserialize, Clone)]
pub struct AggregationDef {
    /// 被聚合的列名。
    pub column: String,

    /// 聚合函数：sum | mean | min | max | count | first | last | std | var | n_unique | median | quantile。
    pub function: String,

    /// 结果列的别名（必填）。
    pub alias: String,

    /// quantile 的分位数（仅 function=quantile 时使用）。
    #[serde(default)]
    pub quantile: Option<f64>,
}

/// 表达式计算列定义。
#[derive(Debug, Deserialize, Clone)]
pub struct ExpressionDef {
    /// 结果列名（必填）。
    pub alias: String,

    /// 表达式字符串，如 "price * quantity"（与 value 二选一）。
    #[serde(default)]
    pub expr: String,

    /// 常量值（字符串、数字、布尔），与 expr 二选一，优先使用。
    #[serde(default)]
    pub value: Option<serde_yaml::Value>,
}

/// 右表：可以是数据源或已存在的数据集引用。
#[derive(Debug, Deserialize, Clone)]
#[serde(untagged)]
pub enum SourceOrRef {
    /// 直接定义数据源。
    Source(Box<SourceDef>),
    /// 引用已注册的数据集名称。
    Ref { dataset: String },
    /// 跨任务引用：task_output: "task_name:dataset_name"
    TaskRef { task_output: String },
}

/// 任务配置（多任务模式）。
#[derive(Debug, Deserialize)]
pub struct TaskConfig {
    /// 任务名称（全局唯一标识，供其他任务引用）。
    pub name: String,

    /// 任务描述（可选）。
    #[serde(default)]
    pub description: Option<String>,

    /// 是否启用该任务（默认 true）。设为 false 时跳过执行。
    #[serde(default = "default_true")]
    pub enable: bool,

    /// 该任务的操作步骤列表。
    pub pipeline: Vec<Step>,
}

/// switch-case 分支定义。
#[derive(Debug, Deserialize, Clone)]
pub struct CaseDef {
    /// 匹配值。
    pub when: serde_yaml::Value,

    /// 结果值（字符串、数字、或 $col 列引用）。
    pub then: serde_yaml::Value,
}

/// 单个变换动作定义（用于多动作管道模式）。
#[derive(Debug, Deserialize, Clone)]
pub struct TransformAction {
    /// 动作类型。
    pub action: String,

    /// 可选参数。
    #[serde(default)]
    pub args: Option<HashMap<String, serde_yaml::Value>>,

    /// 条件（if_else 使用）。
    #[serde(default)]
    pub condition: Option<ConditionRule>,

    /// then / else 分支值（if_else 使用）。
    #[serde(default)]
    pub then_value: Option<serde_yaml::Value>,

    #[serde(default)]
    pub else_value: Option<serde_yaml::Value>,

    /// switch cases（switch 使用）。
    #[serde(default)]
    pub cases: Option<Vec<CaseDef>>,

    /// switch default（switch 使用）。
    #[serde(default)]
    pub default: Option<serde_yaml::Value>,
}

/// 列变换定义（transform 操作）。
#[derive(Debug, Deserialize, Clone)]
pub struct TransformDef {
    /// 目标列名。
    pub column: String,

    /// 动作类型（单动作模式）：md5 | sha256 | uppercase | lowercase | trim | replace | substring | concat | if_else | switch。
    /// 与 actions 互斥。
    #[serde(default)]
    pub action: String,

    /// 多动作管道（按序执行，前一个结果传给下一个）。
    #[serde(default)]
    pub actions: Option<Vec<TransformAction>>,

    /// 输出列名（可选，默认覆盖原列）。
    #[serde(default)]
    pub alias: Option<String>,

    /// 额外参数（replace 的 pattern/replacement；substring 的 start/end；concat 的 columns/separator）。
    #[serde(default)]
    pub args: Option<HashMap<String, serde_yaml::Value>>,

    /// 条件（if_else 使用）。
    #[serde(default)]
    pub condition: Option<ConditionRule>,

    /// then 分支值（if_else 使用，支持字符串、数字、列引用）。
    #[serde(default)]
    pub then_value: Option<serde_yaml::Value>,

    /// else 分支值（if_else 使用）。
    #[serde(default)]
    pub else_value: Option<serde_yaml::Value>,

    /// switch 的分支列表（switch 使用）。
    #[serde(default)]
    pub cases: Option<Vec<CaseDef>>,

    /// switch 的默认值（switch 使用）。
    #[serde(default)]
    pub default: Option<serde_yaml::Value>,
}

/// 输出目标定义。
#[derive(Debug, Deserialize, Clone)]
pub struct TargetDef {
    /// 输出类型："csv"（本地文件，默认）| "bash"（调用脚本处理）。
    #[serde(rename = "type")]
    #[serde(default = "default_target_type")]
    pub target_type: String,

    /// 输出路径（csv 模式为目标文件；bash 模式为脚本输出的目标文件路径）。
    pub path: String,

    /// bash 模式：执行的命令/脚本路径。
    #[serde(default)]
    pub command: Option<String>,

    /// bash 模式：传递给脚本的额外参数。
    #[serde(default)]
    pub args: Option<Vec<String>>,

    /// bash 模式：执行前是否需要用户确认（默认 true）。
    #[serde(default = "default_true")]
    pub confirm: bool,

    /// 是否写入表头（csv 模式）。
    #[serde(default = "default_true")]
    pub has_header: bool,

    /// 分隔符（csv 模式）。
    #[serde(default = "default_comma")]
    pub separator: String,

    /// 远程连接名称（引用 remote 子命令配置的 SFTP/FTP 连接）。
    #[serde(default)]
    pub remote: Option<String>,

    /// 目标表名（mysql 写入模式）。
    #[serde(default)]
    pub table: Option<String>,
}

/// 路径元数据提取配置。
#[derive(Debug, Deserialize, Clone)]
pub struct PathColumnsConfig {
    /// 添加 _source_file 列（文件名）。
    #[serde(default)]
    pub add_source_file: bool,

    /// 添加 _source_path 列（完整路径）。
    #[serde(default)]
    pub add_source_path: bool,

    /// 正则提取规则列表。
    #[serde(default)]
    pub extract: Option<Vec<PathExtract>>,
}

/// 从路径中正则提取列的规则。
#[derive(Debug, Deserialize, Clone)]
pub struct PathExtract {
    /// 输出列名。
    pub name: String,

    /// 正则表达式。
    pub regex: String,

    /// 捕获组索引（从 1 开始，默认 1）。
    #[serde(default = "default_group")]
    pub group: usize,
}

// ── serde 默认值函数 ──

fn default_50000() -> usize {
    50000
}

fn default_true() -> bool {
    true
}

fn default_comma() -> String {
    ",".into()
}



fn default_asc() -> String {
    "asc".into()
}

fn default_keep() -> String {
    "first".into()
}

fn default_group() -> usize {
    1
}

fn default_target_type() -> String {
    "csv".into()
}

impl Default for ExecutionConfig {
    fn default() -> Self {
        Self {
            csv_has_header: default_true(),
            low_memory: false,
            n_threads: None,
            read_chunk_size: default_50000(),
            log_file: None,
            log_level: default_log_level(),
            use_temp_files: false,
            low_memory_mode: None,
            shard_size_mb: None,
            streaming_read: false,
            resume: false,
            workspace: None,
            window_coefficient: default_window_coefficient(),
        }
    }
}

fn default_log_level() -> String {
    "info".into()
}

impl Default for Step {
    fn default() -> Self {
        Self {
            operation: String::new(),
            id: None,
            description: None,
            input: None,
            alias: None,
            source: None,
            conditions: None,
            logic: None,
            by: None,
            limit: None,
            subset: None,
            keep: default_keep(),
            dedup_method: None,
            group_method: None,
            ga_method: None,
            bucket_count: None,
            group_columns: None,
            aggregations: None,
            left: None,
            right: None,
            how: None,
            on: None,
            left_on: None,
            right_on: None,
            suffix: None,
            inputs: None,
            with: None,
            columns: None,
            strict: None,
            target: None,
            input_columns: None,
            output_columns: None,
            output_types: None,
            expressions: None,
            transforms: None,
            n: None,
            fraction: None,
            seed: None,
            with_replacement: None,
            shuffle: None,
            sub_pipeline: None,
            parallel: None,
            max_concurrency: None,
            on_error: None,
            dataset: None,
            directories: None,
            streaming: false,
            skip_existing: None,
            add_source_column: true,
            rename_map: None,
            fill_values: None,
            fill_value: None,
            fill_strategy: None,
            threads: None,
            shard_by: None,
        }
    }
}
