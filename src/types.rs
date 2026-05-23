//! YAML 类型名 与 Polars DataType 之间的映射。

use polars::prelude::DataType;
use std::collections::HashMap;

/// 将 YAML 中的类型名字符串转换为 Polars DataType。
///
/// 支持的类型名：
///
/// | 类型名       | Polars 类型          |
/// |-------------|---------------------|
/// | `str`       | `String`            |
/// | `i8`        | `Int8`             |
/// | `i16`       | `Int16`            |
/// | `i32`       | `Int32`            |
/// | `i64`       | `Int64`            |
/// | `u8`        | `UInt8`            |
/// | `u16`       | `UInt16`           |
/// | `u32`       | `UInt32`           |
/// | `u64`       | `UInt64`           |
/// | `f32`       | `Float32`          |
/// | `f64`       | `Float64`          |
/// | `bool`      | `Boolean`          |
/// | `date`      | `Date`             |
/// | `datetime`  | `Datetime(Ms, None)` |
/// | `time`      | `Time`             |
/// | `cat`       | `Categorical(None)` |
/// | `binary`    | `Binary`           |
/// | `list<str>` | `List(String)`     |
/// | `null`      | `Null`             |
pub fn str_to_dtype(s: &str) -> Option<DataType> {
    match s {
        "str" => Some(DataType::String),
        "i8" => Some(DataType::Int8),
        "i16" => Some(DataType::Int16),
        "i32" => Some(DataType::Int32),
        "i64" => Some(DataType::Int64),
        "u8" => Some(DataType::UInt8),
        "u16" => Some(DataType::UInt16),
        "u32" => Some(DataType::UInt32),
        "u64" => Some(DataType::UInt64),
        "f32" => Some(DataType::Float32),
        "f64" => Some(DataType::Float64),
        "bool" | "boolean" => Some(DataType::Boolean),
        "date" => Some(DataType::Date),
        "datetime" => Some(DataType::Datetime(
            polars::prelude::TimeUnit::Milliseconds,
            None,
        )),
        "time" => Some(DataType::Time),
        "cat" | "categorical" => Some(DataType::Categorical(None, Default::default())),
        "binary" => Some(DataType::Binary),
        "null" => Some(DataType::Null),
        other => {
            // 泛型支持: list<T>
            if let Some(inner) = other
                .strip_prefix("list<")
                .and_then(|s| s.strip_suffix('>'))
            {
                str_to_dtype(inner).map(|inner_dt| DataType::List(Box::new(inner_dt)))
            } else {
                None
            }
        }
    }
}

/// 从 YAML schema 映射（列名 → 类型名）构建 Polars Schema。
pub fn schema_from_map(
    map: &HashMap<String, String>,
) -> Result<polars::prelude::Schema, crate::error::PipelineError> {
    use crate::error::PipelineError;

    let entries: Vec<polars::prelude::Field> = map
        .iter()
        .map(|(name, type_str)| {
            str_to_dtype(type_str)
                .map(|dt| polars::prelude::Field::new(name.as_str().into(), dt))
                .ok_or_else(|| PipelineError::Type(format!(
                    "未知类型: '{}' (列: '{}')",
                    type_str, name
                )))
        })
        .collect::<Result<Vec<_>, _>>()?;

    Ok(polars::prelude::Schema::from_iter(entries))
}
/// 将 serde_yaml::Value 转为 Polars lit 表达式（公共函数）。
pub fn yaml_value_to_lit(val: &serde_yaml::Value) -> polars::prelude::Expr {
    use polars::prelude::*;
    match val {
        serde_yaml::Value::String(s) => lit(s.as_str()),
        serde_yaml::Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                lit(i)
            } else {
                lit(n.as_f64().unwrap_or(0.0))
            }
        }
        serde_yaml::Value::Bool(b) => lit(*b),
        serde_yaml::Value::Null => lit(NULL),
        _ => lit(NULL),
    }
}

