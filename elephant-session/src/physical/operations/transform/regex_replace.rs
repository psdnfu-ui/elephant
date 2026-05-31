//! regex_replace — 正则替换，支持 $0/$1/${name} 分组引用。

use std::sync::Arc;

use arrow::array::{Array, StringArray};
use arrow::record_batch::RecordBatch;
use regex::Captures;

use elephant_common::error::PipelineError;

use crate::physical::operations::common::merge_string_column;

use super::actions::{apply_action, BatchContext};
use super::compile::{CompiledAction, CompiledTransform};
use super::expand::resolve_string_column;
use super::parallel::par_map_rows;

pub fn apply_regex_replace(
    batch: &RecordBatch,
    ct: &CompiledTransform,
) -> Result<RecordBatch, PipelineError> {
    let (_col_idx, string_arr) = resolve_string_column(batch, &ct.column)?;

    let pre_actions: Vec<&CompiledAction> = ct
        .actions
        .iter()
        .filter(|a| !matches!(a, CompiledAction::RegexReplace { .. }))
        .collect();
    let (pattern, replacement) = ct
        .actions
        .iter()
        .find_map(|a| match a {
            CompiledAction::RegexReplace {
                pattern,
                replacement,
            } => Some((pattern, replacement)),
            _ => None,
        })
        .ok_or_else(|| PipelineError::Config("regex_replace 动作未找到".into()))?;

    let ctx = BatchContext { batch };
    let num_rows = string_arr.len();
    let replacement = replacement.clone();

    let out_vals: Vec<Option<String>> = par_map_rows(num_rows, |row| {
        let mut val = if string_arr.is_null(row) {
            None
        } else {
            Some(string_arr.value(row).to_string())
        };

        for action in &pre_actions {
            val = apply_action(action, &val, row, &ctx);
        }

        match val {
            Some(ref s) => pattern
                .replace_all(s, |caps: &Captures| expand_replacement(caps, &replacement))
                .into_owned()
                .into(),
            None => None,
        }
    });

    let out_col_name = ct.alias.as_deref().unwrap_or(&ct.column);
    let new_arr: StringArray = out_vals.iter().map(|opt| opt.as_deref()).collect();
    merge_string_column(
        batch,
        &ct.column,
        if out_col_name == ct.column {
            None
        } else {
            Some(out_col_name)
        },
        Arc::new(new_arr),
    )
}

fn expand_replacement(caps: &Captures<'_>, template: &str) -> String {
    let mut out = String::with_capacity(template.len());
    let mut chars = template.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch == '$' {
            match chars.next() {
                Some('{') => {
                    let mut name = String::new();
                    for c in chars.by_ref() {
                        if c == '}' {
                            break;
                        }
                        name.push(c);
                    }
                    if name == "0" {
                        out.push_str(caps.get(0).map(|m| m.as_str()).unwrap_or(""));
                    } else if let Ok(idx) = name.parse::<usize>() {
                        out.push_str(caps.get(idx).map(|m| m.as_str()).unwrap_or(""));
                    } else {
                        out.push_str(
                            caps.name(&name)
                                .map(|m| m.as_str())
                                .or_else(|| caps.get(0).map(|m| m.as_str()))
                                .unwrap_or(""),
                        );
                    }
                }
                Some(digit) if digit.is_ascii_digit() => {
                    let idx = digit.to_digit(10).unwrap_or(0) as usize;
                    out.push_str(caps.get(idx).map(|m| m.as_str()).unwrap_or(""));
                }
                Some(other) => {
                    out.push('$');
                    out.push(other);
                }
                None => out.push('$'),
            }
        } else {
            out.push(ch);
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use regex::Regex;

    use super::expand_replacement;

    #[test]
    fn replacement_group_refs() {
        let re = Regex::new(r"(\d+)-(\d+)").unwrap();
        let caps = re.captures("2024-05").unwrap();
        assert_eq!(expand_replacement(&caps, "$2/$1"), "05/2024");
        assert_eq!(expand_replacement(&caps, "${1}-${2}"), "2024-05");
    }
}
