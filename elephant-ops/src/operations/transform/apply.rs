//! apply_one_transform — 单列变换：读取源列 → 应用动作管道 → 写入目标列。

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;

use elephant_common::error::PipelineError;

use crate::operations::conditions::eval_condition_rule;

use super::actions::{apply_action, BatchContext, yaml_value_to_string};
use super::compile::{CompiledAction, CompiledTransform};
use super::vector::{apply_vectorized, can_vectorize};

pub fn apply_one_transform(
    batch: &RecordBatch,
    ct: &CompiledTransform,
) -> Result<RecordBatch, PipelineError> {
    if ct.actions.len() == 1 {
        match &ct.actions[0] {
            CompiledAction::IfElse {
                condition,
                then_value,
                else_value,
            } => {
                return apply_if_else(batch, ct, condition, then_value, else_value);
            }
            CompiledAction::Switch { cases, default } => {
                return apply_switch(batch, ct, cases, default.as_ref());
            }
            _ => {}
        }
    }

    if can_vectorize(&ct.actions) {
        return apply_vectorized(batch, &ct.column, ct.alias.as_deref(), &ct.actions);
    }

    let schema = batch.schema();
    let col_idx = schema
        .index_of(&ct.column)
        .map_err(|_| {
            let available: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
            PipelineError::Config(format!(
                "列 '{}' 不存在，可用列: [{}]",
                ct.column,
                available.join(", ")
            ))
        })?;

    let arr = batch.column(col_idx);
    let string_arr = arr
        .as_any()
        .downcast_ref::<StringArray>()
        .ok_or_else(|| PipelineError::Config(format!("列 '{}' 不是字符串类型", ct.column)))?;

    let ctx = BatchContext { batch };

    let result: Vec<Option<String>> = (0..string_arr.len())
        .map(|row| {
            let mut val = if string_arr.is_null(row) {
                None
            } else {
                Some(string_arr.value(row).to_string())
            };
            for action in &ct.actions {
                val = apply_action(action, &val, row, &ctx);
            }
            val
        })
        .collect();

    let new_arr: StringArray = result.iter().map(|opt| opt.as_deref()).collect();
    merge_output_column(batch, &ct.column, ct.alias.as_deref(), Arc::new(new_arr))
}

fn apply_if_else(
    batch: &RecordBatch,
    ct: &CompiledTransform,
    condition: &elephant_config::config::ConditionRule,
    then_value: &serde_yaml::Value,
    else_value: &serde_yaml::Value,
) -> Result<RecordBatch, PipelineError> {
    let mask = eval_condition_rule(batch, condition)?;
    let n = batch.num_rows();
    let then_s = yaml_value_to_string(then_value);
    let else_s = yaml_value_to_string(else_value);

    let result: Vec<Option<String>> = (0..n)
        .map(|i| {
            if mask.is_null(i) || !mask.value(i) {
                else_s.clone()
            } else {
                then_s.clone()
            }
        })
        .collect();

    let new_arr: StringArray = result.iter().map(|v| v.as_deref()).collect();
    merge_output_column(batch, &ct.column, ct.alias.as_deref(), Arc::new(new_arr))
}

fn apply_switch(
    batch: &RecordBatch,
    ct: &CompiledTransform,
    cases: &[elephant_config::config::CaseDef],
    default: Option<&serde_yaml::Value>,
) -> Result<RecordBatch, PipelineError> {
    let schema = batch.schema();
    let col_idx = schema
        .index_of(&ct.column)
        .map_err(|_| PipelineError::Config(format!("列 '{}' 不存在", ct.column)))?;
    let string_arr = batch
        .column(col_idx)
        .as_any()
        .downcast_ref::<StringArray>()
        .ok_or_else(|| PipelineError::Config(format!("列 '{}' 不是字符串类型", ct.column)))?;

    let default_s = default.and_then(yaml_value_to_string);
    let case_pairs: Vec<(String, Option<String>)> = cases
        .iter()
        .map(|c| (yaml_value_to_string(&c.when).unwrap_or_default(), yaml_value_to_string(&c.then)))
        .collect();

    let result: Vec<Option<String>> = (0..string_arr.len())
        .map(|i| {
            let key = if string_arr.is_null(i) {
                String::new()
            } else {
                string_arr.value(i).to_string()
            };
            for (when, then) in &case_pairs {
                if key == *when {
                    return then.clone();
                }
            }
            default_s.clone()
        })
        .collect();

    let new_arr: StringArray = result.iter().map(|v| v.as_deref()).collect();
    merge_output_column(batch, &ct.column, ct.alias.as_deref(), Arc::new(new_arr))
}

pub(crate) fn merge_output_column(
    batch: &RecordBatch,
    column: &str,
    alias: Option<&str>,
    new_arr: ArrayRef,
) -> Result<RecordBatch, PipelineError> {
    let schema = batch.schema();
    let out_col_name = alias.unwrap_or(column);
    let new_field = Field::new(out_col_name, DataType::Utf8, true);

    let mut new_fields: Vec<Field> = Vec::with_capacity(schema.fields().len() + 1);
    let mut new_cols: Vec<ArrayRef> = Vec::with_capacity(schema.fields().len() + 1);

    let mut replaced = false;
    for (i, field) in schema.fields().iter().enumerate() {
        if field.name() == out_col_name {
            new_fields.push(new_field.clone());
            new_cols.push(new_arr.clone());
            replaced = true;
        } else {
            new_fields.push(field.as_ref().clone());
            new_cols.push(batch.column(i).clone());
        }
    }

    if !replaced {
        new_fields.push(new_field);
        new_cols.push(new_arr);
    }

    let new_schema = Arc::new(Schema::new(new_fields));
    Ok(RecordBatch::try_new(new_schema, new_cols)?)
}
