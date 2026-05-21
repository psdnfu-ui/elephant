//! elephant — YAML 驱动的 CSV 数据处理流水线。
//!
//! 使用方法：
//! ```sh
//! elephant run pipeline.yaml         # 运行流水线
//! elephant create                    # 创建基础样例
//! elephant help                      # 查看 YAML 配置参考
//! ```

mod config;
mod context;
mod error;
mod executor;
mod operations;
mod types;

use clap::{Parser, Subcommand};
use std::io::Write;
use std::path::PathBuf;

/// YAML_REFERENCE.md 内容编译到二进制中，不依赖外部文档。
const YAML_REFERENCE: &str = include_str!("../YAML_REFERENCE.md");

const SAMPLE_YAML: &str = r##"# elephant 基础样例配置
# 直接运行: elephant run pipeline.yaml
version: "1.0"
name: "basic_sample"
description: "基础数据处理流水线样例"

# ── 可选：预声明数据集（可在 join 等操作中引用）──
# datasets:
#   lookup:
#     type: "csv"
#     path: "data/lookup.csv"

pipeline:
  # 步骤 1: 读取 CSV 数据
  - operation: "read"
    source:
      type: "csv"
      path: "data/input.csv"           # 修改为你的数据文件路径
      has_header: true
      separator: ","
      # 可选：指定列类型
      # schema:
      #   id: "i64"
      #   name: "str"
      #   amount: "f64"
    alias: "src"

  # 步骤 2: 条件筛选
  - operation: "filter"
    input: "src"
    logic: "and"                       # and | or
    conditions:
      - column: "amount"
        op: "gt"                       # eq|neq|gt|gte|lt|lte|between|isin|contains|startswith|endswith|regex
        value: 0

  # 步骤 3: 排序
  - operation: "sort"
    by:
      - column: "amount"
        order: "desc"                  # asc | desc
    limit: 100                         # 可选：限制结果行数
    alias: "sorted"

  # 步骤 4: 输出到 CSV
  - operation: "write"
    input: "sorted"
    target:
      type: "csv"
      path: "output/result.csv"

# ── 高级示例：分组子 pipeline ──
#   # 对每个 category 分组独立排序取 top 3，写入独立文件
#   - operation: "group_apply"
#     input: "src"
#     group_columns: ["category"]
#     parallel: false                # 可选：并行处理（默认 false）
#     on_error: "abort"              # 可选：skip 跳过失败分组
#     pipeline:
#       - operation: "sort"
#         by:
#           - column: "amount"
#             order: "desc"
#         limit: 3
#       # write 路径支持 {column} 模板，替换为分组值
#       - operation: "write"
#         target:
#           type: "csv"
#           path: "output/group_{category}.csv"
#     alias: "top_per_category"
#
#   # 合并结果再输出汇总
#   - operation: "write"
#     input: "top_per_category"
#     target: { type: "csv", path: "output/top_all.csv" }

# ── 可选：执行配置 ──
# execution:
#   mode: "lazy"                       # lazy | eager | streaming
#   use_temp_files: true               # 每步结果写入临时文件（减少内存）
#   n_threads: 4
#   log_file: "pipeline.log"
#   log_level: "info"

# ── 更多操作类型 ──
#   dedup     — 去重
#   sample    — 随机取样（按行数或比例）
#   group_by     — 分组聚合
#   group_apply  — 分组子 pipeline（对每个分组独立执行操作）
#   join         — 表连接
#   union     — 合并多个数据集
#   cast      — 类型转换
#   with_columns — 计算列（表达式）
#   transform — 列变换（md5/sha256/uppercase/lowercase/trim/replace/substring/concat/format/split/explode/if_else/switch）
# ── 查看完整文档: elephant help
"##;

#[derive(Parser)]
#[command(name = "elephant")]
#[command(version = "0.1.0")]
#[command(about = "YAML 驱动的 CSV 数据处理流水线", long_about = None)]
#[command(disable_help_subcommand = true)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// 运行 YAML 流水线配置文件
    Run {
        /// YAML 配置文件路径
        #[arg(value_name = "YAML_FILE")]
        yaml_file: PathBuf,
    },
    /// 创建基础样例 YAML 配置文件
    Create {
        /// 输出文件路径
        #[arg(short, long, default_value = "pipeline.yaml")]
        output: PathBuf,
    },
    /// 显示 YAML 配置参考文档（编译内置，无需外部文件）
    Help,
}

fn main() {
    let cli = Cli::parse();

    match cli.command {
        Commands::Run { yaml_file } => {
            match executor::run_pipeline(&yaml_file) {
                Ok(()) => {
                    eprintln!("✓ 成功完成");
                }
                Err(e) => {
                    eprintln!("✗ 执行失败: {e}");
                    if let Some(src) = std::error::Error::source(&e) {
                        eprintln!("  原因: {src}");
                    }
                    std::process::exit(1);
                }
            }
        }
        Commands::Create { output } => {
            match std::fs::File::create(&output) {
                Ok(mut f) => {
                    if let Err(e) = f.write_all(SAMPLE_YAML.as_bytes()) {
                        eprintln!("✗ 写入失败: {e}");
                        std::process::exit(1);
                    }
                    eprintln!("✓ 样例配置已创建: {}", output.display());
                    eprintln!("  编辑文件后运行: elephant run {}", output.display());
                }
                Err(e) => {
                    eprintln!("✗ 创建文件失败: {e}");
                    std::process::exit(1);
                }
            }
        }
        Commands::Help => {
            println!("{YAML_REFERENCE}");
        }
    }
}
