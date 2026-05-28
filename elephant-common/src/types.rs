//! YAML 类型名 与 Arrow DataType 之间的映射。

use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use serde_yaml::Value as YamlValue;

/// 将 YAML 中的类型名字符串转换为 Arrow DataType。
pub fn str_to_dtype(type_str: &str) -> Option<DataType> {
    match type_str {
        "str" | "string" | "text" => Some(DataType::Utf8),
        "i8" => Some(DataType::Int8),
        "i16" => Some(DataType::Int16),
        "i32" => Some(DataType::Int32),
        "i64" | "int" | "integer" => Some(DataType::Int64),
        "u8" => Some(DataType::UInt8),
        "u16" => Some(DataType::UInt16),
        "u32" => Some(DataType::UInt32),
        "u64" => Some(DataType::UInt64),
        "f32" | "float" => Some(DataType::Float32),
        "f64" | "double" => Some(DataType::Float64),
        "bool" | "boolean" => Some(DataType::Boolean),
        "date" => Some(DataType::Date32),
        "datetime" | "timestamp" => Some(DataType::Timestamp(TimeUnit::Millisecond, None)),
        "time" => Some(DataType::Time64(TimeUnit::Microsecond)),
        "binary" | "bytes" => Some(DataType::Binary),
        "null" => Some(DataType::Null),
        _ => None,
    }
}

/// 构建 Arrow Schema（按列名和 YAML 类型字符串列表）。
pub fn build_schema(columns: &[(&str, &str)]) -> Schema {
    let fields: Vec<Field> = columns
        .iter()
        .map(|(name, type_str)| {
            let dtype = str_to_dtype(type_str).unwrap_or(DataType::Utf8);
            Field::new(*name, dtype, true)
        })
        .collect();
    Schema::new(fields)
}

/// 将 YAML 值转换为 Arrow 标量字面量（用于 filter/with_columns 表达式构建）。
pub fn yaml_value_to_scalar(val: &YamlValue) -> YamlValue {
    val.clone()
}

/// 获取 DataType 的默认值表达式（用于 fill_null）。
pub fn dtype_default(dtype: &DataType) -> YamlValue {
    match dtype {
        DataType::Utf8 | DataType::LargeUtf8 => YamlValue::String(String::new()),
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 => YamlValue::Number(0.into()),
        DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64 => YamlValue::Number(0.into()),
        DataType::Float32 | DataType::Float64 => YamlValue::Number(serde_yaml::Number::from(0.0f64)),
        DataType::Boolean => YamlValue::Bool(false),
        _ => YamlValue::Null,
    }
}

/// 比较两个 DataType 是否兼容（可以安全 cast）。
pub fn types_compatible(from: &DataType, to: &DataType) -> bool {
    use DataType::*;
    matches!(
        (from, to),
        (Utf8, Utf8)
            | (Utf8, LargeUtf8)
            | (Int8 | Int16 | Int32 | Int64, Int8 | Int16 | Int32 | Int64)
            | (UInt8 | UInt16 | UInt32 | UInt64, UInt8 | UInt16 | UInt32 | UInt64)
            | (Float32 | Float64, Float32 | Float64)
            | (Boolean, Boolean)
            | (Date32, Date32)
            | (Timestamp(_, _), Timestamp(_, _))
    )
}
