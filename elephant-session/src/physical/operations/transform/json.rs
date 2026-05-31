//! JSON JSONPath 提取与数组展开。

use std::sync::Arc;

use arrow::array::{Array, StringArray};
use arrow::record_batch::RecordBatch;
use jsonpath_rust::{JsonPath, JsonPathValue};
use serde_json::Value;

use elephant_common::error::PipelineError;

use crate::physical::operations::common::merge_string_column;

use super::actions::{apply_action, BatchContext};
use super::compile::{CompiledAction, CompiledTransform};
use super::expand::{expand_batch_by_row_map, resolve_string_column};
use super::parallel::{par_expand_rows, par_map_rows, RowExpandChunk};

pub fn apply_json_extract(
    batch: &RecordBatch,
    ct: &CompiledTransform,
) -> Result<RecordBatch, PipelineError> {
    let (col_idx, string_arr) = resolve_string_column(batch, &ct.column)?;
    let json_path = extract_json_path(ct)?;

    let pre_actions = pre_actions_without_json(ct);
    let ctx = BatchContext { batch };
    let num_rows = string_arr.len();

    let out_vals: Vec<Option<String>> = par_map_rows(num_rows, |row| {
        let mut val = cell_string(string_arr, row);
        for action in &pre_actions {
            val = apply_action(action, &val, row, &ctx);
        }
        match val {
            Some(ref s) => parse_and_extract(s, json_path.as_ref()),
            None => None,
        }
    });

    write_string_column(batch, col_idx, ct, out_vals)
}

pub fn apply_json_explode(
    batch: &RecordBatch,
    ct: &CompiledTransform,
) -> Result<RecordBatch, PipelineError> {
    let (_, string_arr) = resolve_string_column(batch, &ct.column)?;
    let json_path = extract_json_path(ct)?;

    let pre_actions = pre_actions_without_json(ct);
    let ctx = BatchContext { batch };
    let num_rows = string_arr.len();

    let (exploded_vals, row_map) = par_expand_rows(num_rows, |row| {
        let mut chunk = RowExpandChunk::default();
        let mut val = cell_string(string_arr, row);
        for action in &pre_actions {
            val = apply_action(action, &val, row, &ctx);
        }
        match val {
            Some(ref s) => match parse_and_explode_items(s, json_path.as_ref()) {
                Ok(items) if !items.is_empty() => chunk.push_items(row, &items),
                _ => chunk.push_null(row),
            },
            None => chunk.push_null(row),
        }
        chunk
    });

    let out_col_name = ct.alias.as_deref().unwrap_or(&ct.column);
    expand_batch_by_row_map(batch, out_col_name, exploded_vals, &row_map)
}

fn extract_json_path(ct: &CompiledTransform) -> Result<Arc<JsonPath>, PipelineError> {
    ct.actions
        .iter()
        .find_map(|a| match a {
            CompiledAction::JsonExtract { path } | CompiledAction::JsonExplode { path } => {
                Some(Arc::clone(path))
            }
            _ => None,
        })
        .ok_or_else(|| PipelineError::Config("json 动作缺少 path".into()))
}

fn pre_actions_without_json<'a>(
    ct: &'a CompiledTransform,
) -> Vec<&'a CompiledAction> {
    ct.actions
        .iter()
        .filter(|a| {
            !matches!(
                a,
                CompiledAction::JsonExtract { .. } | CompiledAction::JsonExplode { .. }
            )
        })
        .collect()
}

fn cell_string(arr: &StringArray, row: usize) -> Option<String> {
    if arr.is_null(row) {
        None
    } else {
        Some(arr.value(row).to_string())
    }
}

fn parse_json(s: &str) -> Result<Value, PipelineError> {
    serde_json::from_str(s).map_err(|e| PipelineError::Config(format!("无效 JSON: {e}")))
}

fn json_path_value_as_ref<'a>(v: &'a JsonPathValue<'a, Value>) -> Option<&'a Value> {
    match v {
        JsonPathValue::Slice(data, _) => Some(data),
        JsonPathValue::NewValue(data) => Some(data),
        JsonPathValue::NoValue => None,
    }
}

fn parse_and_extract(s: &str, path: &JsonPath) -> Option<String> {
    let json = parse_json(s).ok()?;
    let found = path.find_slice(&json);
    found
        .first()
        .and_then(json_path_value_as_ref)
        .map(value_to_string)
}

/// 从 JSON 字符串按 JSONPath 提取标量值（供 pre-action 管道复用）。
pub fn extract_json_path_value(s: &str, path: &JsonPath) -> Option<String> {
    parse_and_extract(s, path)
}

fn parse_and_explode_items(s: &str, path: &JsonPath) -> Result<Vec<String>, PipelineError> {
    let json = parse_json(s)?;
    let found = path.find_slice(&json);
    if found.is_empty() {
        return Ok(vec![]);
    }
    if found.len() == 1 {
        if let Some(Value::Array(arr)) = json_path_value_as_ref(&found[0]) {
            return Ok(arr.iter().map(value_to_string).collect());
        }
    }
    Ok(found
        .iter()
        .filter_map(json_path_value_as_ref)
        .map(value_to_string)
        .collect())
}

fn value_to_string(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        Value::Null => String::new(),
        other => other.to_string(),
    }
}

fn write_string_column(
    batch: &RecordBatch,
    _col_idx: usize,
    ct: &CompiledTransform,
    out_vals: Vec<Option<String>>,
) -> Result<RecordBatch, PipelineError> {
    let out_col_name = ct.alias.as_deref().unwrap_or(&ct.column);
    let new_arr: StringArray = out_vals.iter().map(|opt| opt.as_deref()).collect();
    if out_col_name == ct.column {
        merge_string_column(batch, &ct.column, None, Arc::new(new_arr))
    } else if batch.schema().index_of(out_col_name).is_ok() {
        merge_string_column(batch, out_col_name, Some(out_col_name), Arc::new(new_arr))
    } else {
        merge_string_column(batch, &ct.column, ct.alias.as_deref(), Arc::new(new_arr))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extract_nested_field() {
        let path = JsonPath::try_from("$.a.b").unwrap();
        let json = r#"{"a":{"b":"ok"}}"#;
        assert_eq!(parse_and_extract(json, &path).as_deref(), Some("ok"));
    }

    #[test]
    fn explode_array_items() {
        let path = JsonPath::try_from("$.items").unwrap();
        let json = r#"{"items":["x","y"]}"#;
        let items = parse_and_explode_items(json, &path).unwrap();
        assert_eq!(items, vec!["x".to_string(), "y".to_string()]);
    }
}
