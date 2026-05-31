//! fill_null — 空值填充。

use std::collections::HashMap;
use std::sync::Arc;

use arrow::array::{ArrayRef, Float64Array, Int64Array, StringArray};
use arrow::datatypes::DataType;
use arrow::record_batch::RecordBatch;
use elephant_common::error::PipelineError;
use elephant_common::types::dtype_default;
use elephant_common::config::Step;
use crate::runtime::ExecutionContext;
use serde_yaml::Value as YamlValue;

use crate::physical::operations::common::{resolve_alias, store_shard_map_output};
use crate::physical::operations::Operation;
use crate::physical::shard::{shard_map, MapConfig};

#[derive(Default)]
pub struct FillNullOp;

impl Operation for FillNullOp {
    fn name(&self) -> &'static str {
        "fill_null"
    }

    fn execute(&self, step: &Step, ctx: &mut dyn ExecutionContext) -> Result<(), PipelineError> {
        let alias = resolve_alias(step, "filled");
        let strategy = step
            .fill_strategy
            .clone()
            .unwrap_or_else(|| "value".to_string());
        if strategy != "value" && strategy != "zero" {
            return Err(PipelineError::Config(format!(
                "fill_null: 暂不支持策略 '{strategy}'（可用 value / zero）"
            )));
        }

        let fill_values = step.fill_values.clone().unwrap_or_default();
        let global_fill = step.fill_value.clone();
        let input_name = step.input.as_deref().unwrap_or("");
        let prefix = format!("fill_null_{alias}");

        let out_fs = shard_map(
            step,
            ctx,
            input_name,
            "fill_null",
            &prefix,
            MapConfig::preserve_layout(),
            move |batch| fill_null_batch(&batch, &fill_values, global_fill.as_ref(), &strategy),
        )?;
        store_shard_map_output(ctx, &alias, out_fs)
    }
}

fn fill_null_batch(
    batch: &RecordBatch,
    fill_values: &HashMap<String, YamlValue>,
    global_fill: Option<&YamlValue>,
    strategy: &str,
) -> Result<RecordBatch, PipelineError> {
    let schema = batch.schema();
    let mut cols: Vec<ArrayRef> = batch.columns().to_vec();

    for (i, field) in schema.fields().iter().enumerate() {
        let fill_val = if strategy == "zero" {
            Some(dtype_default(field.data_type()))
        } else {
            fill_values
                .get(field.name())
                .cloned()
                .or_else(|| global_fill.cloned())
        };

        let Some(val) = fill_val else {
            continue;
        };

        let fill_arr = yaml_scalar_to_array(&val, field.data_type(), batch.num_rows())?;
        cols[i] = fill_null_array(&cols[i], &fill_arr)?;
    }

    Ok(RecordBatch::try_new(schema, cols)?)
}

fn fill_null_array(original: &ArrayRef, fill: &ArrayRef) -> Result<ArrayRef, PipelineError> {
    use arrow::array::Array;
    use arrow::compute::is_null;

    let nulls = is_null(original.as_ref()).map_err(PipelineError::Arrow)?;
    let len = original.len();
    match original.data_type() {
        DataType::Utf8 | DataType::LargeUtf8 => {
            let orig = original
                .as_any()
                .downcast_ref::<StringArray>()
                .ok_or_else(|| PipelineError::Type("fill_null: 类型错误".into()))?;
            let fill = fill
                .as_any()
                .downcast_ref::<StringArray>()
                .ok_or_else(|| PipelineError::Type("fill_null: 类型错误".into()))?;
            let values: Vec<Option<&str>> = (0..len)
                .map(|i| {
                    if nulls.value(i) {
                        Some(fill.value(i))
                    } else {
                        Some(orig.value(i))
                    }
                })
                .collect();
            Ok(Arc::new(StringArray::from(values)) as ArrayRef)
        }
        DataType::Int64 => {
            let orig = original
                .as_any()
                .downcast_ref::<Int64Array>()
                .ok_or_else(|| PipelineError::Type("fill_null: 类型错误".into()))?;
            let fill = fill
                .as_any()
                .downcast_ref::<Int64Array>()
                .ok_or_else(|| PipelineError::Type("fill_null: 类型错误".into()))?;
            let values: Vec<Option<i64>> = (0..len)
                .map(|i| {
                    if nulls.value(i) {
                        Some(fill.value(i))
                    } else {
                        Some(orig.value(i))
                    }
                })
                .collect();
            Ok(Arc::new(Int64Array::from(values)) as ArrayRef)
        }
        DataType::Float64 => {
            let orig = original
                .as_any()
                .downcast_ref::<Float64Array>()
                .ok_or_else(|| PipelineError::Type("fill_null: 类型错误".into()))?;
            let fill = fill
                .as_any()
                .downcast_ref::<Float64Array>()
                .ok_or_else(|| PipelineError::Type("fill_null: 类型错误".into()))?;
            let values: Vec<Option<f64>> = (0..len)
                .map(|i| {
                    if nulls.value(i) {
                        Some(fill.value(i))
                    } else {
                        Some(orig.value(i))
                    }
                })
                .collect();
            Ok(Arc::new(Float64Array::from(values)) as ArrayRef)
        }
        DataType::Boolean => {
            let orig = original
                .as_any()
                .downcast_ref::<arrow::array::BooleanArray>()
                .ok_or_else(|| PipelineError::Type("fill_null: 类型错误".into()))?;
            let fill = fill
                .as_any()
                .downcast_ref::<arrow::array::BooleanArray>()
                .ok_or_else(|| PipelineError::Type("fill_null: 类型错误".into()))?;
            let values: Vec<Option<bool>> = (0..len)
                .map(|i| {
                    if nulls.value(i) {
                        Some(fill.value(i))
                    } else {
                        Some(orig.value(i))
                    }
                })
                .collect();
            Ok(Arc::new(arrow::array::BooleanArray::from(values)) as ArrayRef)
        }
        other => Err(PipelineError::Type(format!(
            "fill_null: 不支持的列类型 {other:?}"
        ))),
    }
}

fn yaml_scalar_to_array(
    val: &YamlValue,
    dtype: &DataType,
    len: usize,
) -> Result<ArrayRef, PipelineError> {
    match dtype {
        DataType::Utf8 | DataType::LargeUtf8 => {
            let s = yaml_to_string(val);
            Ok(Arc::new(StringArray::from(vec![s.as_str(); len])) as ArrayRef)
        }
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 => {
            let n = yaml_to_i64(val);
            Ok(Arc::new(Int64Array::from(vec![n; len])) as ArrayRef)
        }
        DataType::Float32 | DataType::Float64 => {
            let f = yaml_to_f64(val);
            Ok(Arc::new(Float64Array::from(vec![f; len])) as ArrayRef)
        }
        DataType::Boolean => {
            let b = val.as_bool().unwrap_or(false);
            Ok(Arc::new(arrow::array::BooleanArray::from(vec![b; len])) as ArrayRef)
        }
        other => Err(PipelineError::Type(format!(
            "fill_null: 不支持的列类型 {other:?}"
        ))),
    }
}

fn yaml_to_string(val: &YamlValue) -> String {
    match val {
        YamlValue::String(s) => s.clone(),
        YamlValue::Number(n) => n.to_string(),
        YamlValue::Bool(b) => b.to_string(),
        YamlValue::Null => String::new(),
        other => format!("{other:?}"),
    }
}

fn yaml_to_i64(val: &YamlValue) -> i64 {
    val.as_i64()
        .or_else(|| val.as_f64().map(|f| f as i64))
        .unwrap_or(0)
}

fn yaml_to_f64(val: &YamlValue) -> f64 {
    val.as_f64()
        .or_else(|| val.as_i64().map(|n| n as f64))
        .unwrap_or(0.0)
}
