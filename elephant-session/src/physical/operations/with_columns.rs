//! with_columns — 计算列。

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, Float64Array, Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use elephant_common::error::PipelineError;
use elephant_common::config::{ExpressionDef, Step};
use crate::runtime::ExecutionContext;
use serde_yaml::Value as YamlValue;

use crate::physical::operations::common::{resolve_alias, resolve_shard_prefix, store_shard_map_output};
use crate::physical::operations::Operation;
use crate::physical::shard::{shard_map, MapConfig};

#[derive(Default)]
pub struct WithColumnsOp;

impl Operation for WithColumnsOp {
    fn name(&self) -> &'static str {
        "with_columns"
    }

    fn execute(&self, step: &Step, ctx: &mut dyn ExecutionContext) -> Result<(), PipelineError> {
        let alias = resolve_alias(step, "computed");
        let expressions = step
            .expressions
            .clone()
            .ok_or_else(|| PipelineError::Config("with_columns: expressions 缺失".into()))?;
        if expressions.is_empty() {
            return Err(PipelineError::Config(
                "with_columns: expressions 不能为空".into(),
            ));
        }

        let input_name = step.input.as_deref().unwrap_or("");
        let prefix = resolve_shard_prefix(ctx, &format!("with_columns_{alias}"));
        let out_fs = shard_map(
            step,
            ctx,
            input_name,
            "with_columns",
            &prefix,
            MapConfig::preserve_layout(),
            move |batch| with_columns_batch(&batch, &expressions),
        )?;
        store_shard_map_output(ctx, &alias, out_fs)
    }
}

fn with_columns_batch(
    batch: &RecordBatch,
    expressions: &[ExpressionDef],
) -> Result<RecordBatch, PipelineError> {
    let mut cols: Vec<ArrayRef> = batch.columns().to_vec();
    let mut fields: Vec<Field> = batch
        .schema()
        .fields()
        .iter()
        .map(|f| f.as_ref().clone())
        .collect();

    for expr in expressions {
        let (array, field) = eval_expression(batch, expr)?;
        cols.push(array);
        fields.push(field);
    }

    Ok(RecordBatch::try_new(Arc::new(Schema::new(fields)), cols)?)
}

fn eval_expression(
    batch: &RecordBatch,
    expr: &ExpressionDef,
) -> Result<(ArrayRef, Field), PipelineError> {
    if let Some(ref val) = expr.value {
        let dtype = infer_yaml_dtype(val);
        let array = yaml_scalar_to_array(val, &dtype, batch.num_rows())?;
        return Ok((
            array,
            Field::new(expr.alias.as_str(), dtype, true),
        ));
    }

    let expr_str = expr.expr.trim();
    if expr_str.is_empty() {
        return Err(PipelineError::Config(format!(
            "with_columns: 列 '{}' 缺少 expr 或 value",
            expr.alias
        )));
    }

    for op in ["/", "*", "+", "-"] {
        if let Some((left, right)) = expr_str.split_once(op) {
            let left = left.trim();
            let right = right.trim();
            let left_arr = column_or_literal(batch, left)?;
            let right_arr = column_or_literal(batch, right)?;
            let result = binary_op(&left_arr, op, &right_arr)?;
            let dtype = result.data_type().clone();
            return Ok((
                result,
                Field::new(expr.alias.as_str(), dtype, true),
            ));
        }
    }

    let array = column_or_literal(batch, expr_str)?;
    let dtype = array.data_type().clone();
    Ok((
        array,
        Field::new(expr.alias.as_str(), dtype, true),
    ))
}

fn column_or_literal(batch: &RecordBatch, token: &str) -> Result<ArrayRef, PipelineError> {
    if let Ok(idx) = batch.schema().index_of(token) {
        return Ok(batch.column(idx).clone());
    }
    if let Ok(n) = token.parse::<f64>() {
        return Ok(Arc::new(Float64Array::from(vec![n; batch.num_rows()])) as ArrayRef);
    }
    if let Ok(n) = token.parse::<i64>() {
        return Ok(Arc::new(Int64Array::from(vec![n; batch.num_rows()])) as ArrayRef);
    }
    Err(PipelineError::Config(format!(
        "with_columns: 无法解析 '{token}'（非列名或数字字面量）"
    )))
}

fn binary_op(left: &ArrayRef, op: &str, right: &ArrayRef) -> Result<ArrayRef, PipelineError> {
    let l = cast_to_f64(left)?;
    let r = cast_to_f64(right)?;
    let len = l.len();
    let mut out = Vec::with_capacity(len);
    for i in 0..len {
        let lv = if l.is_null(i) { f64::NAN } else { l.value(i) };
        let rv = if r.is_null(i) { f64::NAN } else { r.value(i) };
        let v = match op {
            "/" => lv / rv,
            "*" => lv * rv,
            "+" => lv + rv,
            "-" => lv - rv,
            _ => {
                return Err(PipelineError::Config(format!(
                    "with_columns: 不支持运算符 '{op}'"
                )))
            }
        };
        out.push(v);
    }
    Ok(Arc::new(Float64Array::from(out)) as ArrayRef)
}

fn cast_to_f64(arr: &ArrayRef) -> Result<Float64Array, PipelineError> {
    if arr.data_type() == &DataType::Float64 {
        let a = arr
            .as_any()
            .downcast_ref::<Float64Array>()
            .ok_or_else(|| PipelineError::Type("内部类型错误".into()))?;
        return Ok(a.clone());
    }
    if arr.data_type() == &DataType::Int64 {
        let a = arr
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or_else(|| PipelineError::Type("内部类型错误".into()))?;
        let vals: Vec<f64> = (0..a.len()).map(|i| a.value(i) as f64).collect();
        return Ok(Float64Array::from(vals));
    }
    Err(PipelineError::Type(format!(
        "with_columns: 算术运算需要数值列，实际 {:?}",
        arr.data_type()
    )))
}

fn infer_yaml_dtype(val: &YamlValue) -> DataType {
    if val.is_bool() {
        DataType::Boolean
    } else if val.is_number() {
        DataType::Float64
    } else {
        DataType::Utf8
    }
}

fn yaml_scalar_to_array(
    val: &YamlValue,
    dtype: &DataType,
    len: usize,
) -> Result<ArrayRef, PipelineError> {
    match dtype {
        DataType::Utf8 | DataType::LargeUtf8 => {
            let s = match val {
                YamlValue::String(s) => s.as_str(),
                YamlValue::Number(_) => return Err(PipelineError::Config("类型不匹配".into())),
                YamlValue::Bool(_) => return Err(PipelineError::Config("类型不匹配".into())),
                YamlValue::Null => "",
                _ => return Err(PipelineError::Config("类型不匹配".into())),
            };
            Ok(Arc::new(StringArray::from(vec![s; len])) as ArrayRef)
        }
        DataType::Float64 => {
            let f = val.as_f64().or_else(|| val.as_i64().map(|n| n as f64)).unwrap_or(0.0);
            Ok(Arc::new(Float64Array::from(vec![f; len])) as ArrayRef)
        }
        DataType::Boolean => {
            Ok(Arc::new(arrow::array::BooleanArray::from(vec![
                val.as_bool().unwrap_or(false);
                len
            ])) as ArrayRef)
        }
        other => Err(PipelineError::Type(format!(
            "with_columns: 不支持的常量类型 {other:?}"
        ))),
    }
}
