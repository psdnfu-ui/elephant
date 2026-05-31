//! apply_action — 12 种原子变换动作的实现。

use arrow::array::{Array, StringArray};
use arrow::record_batch::RecordBatch;

use super::compile::CompiledAction;

/// 单行上下文，提供对 batch 中所有列的访问（供 concat/format 使用）。
pub struct BatchContext<'a> {
    pub batch: &'a RecordBatch,
}

/// 对单个值执行动作链（管道中的一个环节）。
pub fn apply_action(
    action: &CompiledAction,
    val: &Option<String>,
    row: usize,
    ctx: &BatchContext,
) -> Option<String> {
    let s = val.as_deref()?;
    match action {
        CompiledAction::Md5 => {
            let hash = md5::compute(s.as_bytes());
            Some(format!("{hash:x}"))
        }
        CompiledAction::Sha256 => {
            use sha2::Digest;
            let hash = sha2::Sha256::digest(s.as_bytes());
            Some(format!("{hash:x}"))
        }
        CompiledAction::Uppercase => Some(s.to_uppercase()),
        CompiledAction::Lowercase => Some(s.to_lowercase()),
        CompiledAction::Trim => Some(s.trim().to_string()),
        CompiledAction::Replace { pattern, replacement } => {
            Some(pattern.replace_all(s, replacement.as_str()).into_owned())
        }
        CompiledAction::Substring { start, end } => {
            let chars: Vec<char> = s.chars().collect();
            let len = chars.len() as isize;
            let s_idx = if *start < 0 { (len + start).max(0) } else { (*start).min(len) } as usize;
            let e_idx = match end {
                Some(e) if *e < 0 => ((len + e).max(0) as usize).min(chars.len()),
                Some(e) => (*e as usize).min(chars.len()),
                None => chars.len(),
            };
            if s_idx >= e_idx { return Some(String::new()); }
            Some(chars[s_idx..e_idx].iter().collect())
        }
        CompiledAction::Concat { columns, separator } => {
            let parts: Vec<String> = columns.iter()
                .filter_map(|col| get_column_value(ctx.batch, col, row))
                .collect();
            Some(parts.join(separator))
        }
        CompiledAction::Format { template } => {
            let mut result = template.clone();
            for field in ctx.batch.schema().fields() {
                let placeholder = format!("{{{}}}", field.name());
                let col_val = get_column_value(ctx.batch, field.name(), row)
                    .unwrap_or_default();
                result = result.replace(&placeholder, &col_val);
            }
            Some(result)
        }
        CompiledAction::Split { delimiter, index } => {
            let parts: Vec<&str> = s.split(delimiter).collect();
            match index {
                Some(i) => parts.get(*i).map(|p| p.to_string()),
                None => Some(parts.first().map(|p| p.to_string()).unwrap_or_default()),
            }
        }
        CompiledAction::Explode { delimiter: _ } => Some(s.to_string()),
        CompiledAction::JsonExtract { path } => {
            super::json::extract_json_path_value(s, path.as_ref())
        }
        CompiledAction::RegexExtract { .. }
        | CompiledAction::RegexReplace { .. }
        | CompiledAction::RegexExplode { .. }
        | CompiledAction::JsonExplode { .. }
        | CompiledAction::XmlExtract { .. }
        | CompiledAction::XmlExplode { .. } => Some(s.to_string()),
        CompiledAction::IfElse { .. } | CompiledAction::Switch { .. } => Some(s.to_string()),
    }
}

pub fn yaml_value_to_string(val: &serde_yaml::Value) -> Option<String> {
    match val {
        serde_yaml::Value::String(s) => Some(s.clone()),
        serde_yaml::Value::Number(n) => Some(n.to_string()),
        serde_yaml::Value::Bool(b) => Some(b.to_string()),
        serde_yaml::Value::Null => None,
        other => Some(format!("{other:?}")),
    }
}

pub fn get_column_value(batch: &RecordBatch, col_name: &str, row: usize) -> Option<String> {
    let idx = batch.schema().index_of(col_name).ok()?;
    let arr = batch.column(idx);
    let str_arr = arr.as_any().downcast_ref::<StringArray>()?;
    if str_arr.is_null(row) { None } else { Some(str_arr.value(row).to_string()) }
}
