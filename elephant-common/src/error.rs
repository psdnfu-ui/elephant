use arrow::error::ArrowError;
use thiserror::Error;

#[derive(Error, Debug)]
pub enum PipelineError {
    #[error("IO 错误: {0}")]
    Io(#[from] std::io::Error),

    #[error("Arrow 错误: {0}")]
    Arrow(#[from] ArrowError),

    #[error("Parquet 错误: {0}")]
    Parquet(#[from] parquet::errors::ParquetError),

    #[error("YAML 解析错误: {0}")]
    Yaml(#[from] serde_yaml::Error),

    #[error("配置错误: {0}")]
    Config(String),

    #[error("类型错误: {0}")]
    Type(String),

    #[error("操作错误: {0}")]
    Operation(String),

    #[error("数据集不存在: {0}")]
    DatasetNotFound(String),

    #[error("不支持的表达式: {0}")]
    UnsupportedExpression(String),

    #[error("内存不足: 预估需要 {estimated_gb:.1}GB, 系统有 {available_gb:.1}GB")]
    Memory { estimated_gb: f64, available_gb: f64 },

    #[error("检查点错误: {0}")]
    Checkpoint(String),
}

impl PipelineError {
    /// 获取进程退出码。
    pub fn exit_code(&self) -> i32 {
        match self {
            PipelineError::Io(_) => 2,
            PipelineError::Arrow(_) => 3,
            PipelineError::Parquet(_) => 4,
            PipelineError::Yaml(_) => 5,
            PipelineError::Config(_) => 6,
            PipelineError::Type(_) => 7,
            PipelineError::Operation(_) => 8,
            PipelineError::DatasetNotFound(_) => 9,
            PipelineError::UnsupportedExpression(_) => 10,
            PipelineError::Memory { .. } => 11,
            PipelineError::Checkpoint(_) => 12,
        }
    }
}
