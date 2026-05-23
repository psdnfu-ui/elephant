use thiserror::Error;

#[derive(Error, Debug)]
pub enum PipelineError {
    #[error("IO 错误: {0}")]
    Io(#[from] std::io::Error),

    #[error("Polars 错误: {0}")]
    Polars(#[from] polars::prelude::PolarsError),

    #[error("YAML 解析错误: {0}")]
    Yaml(#[from] serde_yaml::Error),

    #[error("配置错误: {0}")]
    Config(String),

    #[error("类型错误: {0}")]
    Type(String),

    #[error("操作错误: {0}")]
    Operation(String),

    #[error("数据集未找到: '{0}'")]
    DatasetNotFound(String),

    #[error("操作不支持: '{0}'")]
    UnsupportedOperation(String),

    #[error("缺少必要字段: {0}")]
    MissingField(String),

    #[error("表达式解析错误: {0}")]
    Expression(String),

    #[error("条件值类型不支持: {0}")]
    UnsupportedConditionValue(String),
}
