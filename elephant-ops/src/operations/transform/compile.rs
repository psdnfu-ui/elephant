//! TransformDef → CompiledTransform 编译模块。

use std::collections::HashMap;

use regex::Regex;

use elephant_common::error::PipelineError;
use elephant_config::config::{CaseDef, ConditionRule, TransformAction, TransformDef};

/// 预编译后的单个 transform。
#[derive(Clone)]
pub struct CompiledTransform {
    pub column: String,
    pub alias: Option<String>,
    pub actions: Vec<CompiledAction>,
}

#[derive(Clone)]
pub struct RegexGroup {
    pub name: String,
    pub index: usize,
}

#[derive(Clone)]
pub enum CompiledAction {
    Md5,
    Sha256,
    Uppercase,
    Lowercase,
    Trim,
    Replace { pattern: Regex, replacement: String },
    Substring { start: isize, end: Option<isize> },
    Concat { columns: Vec<String>, separator: String },
    Format { template: String },
    Split { delimiter: String, index: Option<usize> },
    Explode { delimiter: String },
    RegexExtract { pattern: Regex, groups: Vec<RegexGroup> },
    IfElse {
        condition: ConditionRule,
        then_value: serde_yaml::Value,
        else_value: serde_yaml::Value,
    },
    Switch {
        cases: Vec<CaseDef>,
        default: Option<serde_yaml::Value>,
    },
}

pub fn compile_transforms(defs: &[TransformDef]) -> Result<Vec<CompiledTransform>, PipelineError> {
    defs.iter().map(compile_one).collect()
}

fn compile_one(def: &TransformDef) -> Result<CompiledTransform, PipelineError> {
    let actions = if let Some(ref acts) = def.actions {
        compile_actions(acts)?
    } else if !def.action.is_empty() {
        let ta = TransformAction {
            action: def.action.clone(),
            args: def.args.clone(),
            condition: def.condition.clone(),
            then_value: def.then_value.clone(),
            else_value: def.else_value.clone(),
            cases: def.cases.clone(),
            default: def.default.clone(),
        };
        compile_actions(&[ta])?
    } else {
        return Err(PipelineError::Config("transform 缺少 action 或 actions".into()));
    };

    Ok(CompiledTransform {
        column: def.column.clone(),
        alias: def.alias.clone(),
        actions,
    })
}

fn compile_actions(acts: &[TransformAction]) -> Result<Vec<CompiledAction>, PipelineError> {
    acts.iter().map(compile_action).collect()
}

fn compile_action(a: &TransformAction) -> Result<CompiledAction, PipelineError> {
    let args = a.args.as_ref();
    match a.action.as_str() {
        "md5"       => Ok(CompiledAction::Md5),
        "sha256"    => Ok(CompiledAction::Sha256),
        "uppercase" => Ok(CompiledAction::Uppercase),
        "lowercase" => Ok(CompiledAction::Lowercase),
        "trim"      => Ok(CompiledAction::Trim),
        "replace" => {
            let pattern = get_str_arg(args, "pattern")?;
            let replacement = get_str_arg(args, "replacement").unwrap_or("");
            let re = Regex::new(pattern)
                .map_err(|e| PipelineError::Config(format!("replace pattern 无效: {e}")))?;
            Ok(CompiledAction::Replace { pattern: re, replacement: replacement.to_string() })
        }
        "substring" => {
            let start: isize = get_usize_arg(args, "start").map(|v| v as isize).unwrap_or(0);
            let end: Option<isize> = get_usize_arg(args, "end")
                .map(|v| v as isize)
                .ok()
                .or_else(|| {
                    get_usize_arg(args, "length")
                        .ok()
                        .map(|len| start.saturating_add(len as isize))
                });
            Ok(CompiledAction::Substring { start, end })
        }
        "concat" => {
            let columns: Vec<String> = get_list_arg(args, "columns")?;
            let separator = get_str_arg(args, "separator").unwrap_or("").to_string();
            Ok(CompiledAction::Concat { columns, separator })
        }
        "format" => {
            let template = get_str_arg(args, "template")?.to_string();
            Ok(CompiledAction::Format { template })
        }
        "split" => {
            let delimiter = get_str_arg(args, "delimiter")?.to_string();
            let index = get_usize_arg(args, "index").ok();
            Ok(CompiledAction::Split { delimiter, index })
        }
        "explode" => {
            let delimiter = get_str_arg(args, "delimiter")?.to_string();
            Ok(CompiledAction::Explode { delimiter })
        }
        "regex_extract" => {
            let pattern = get_str_arg(args, "pattern")?;
            let re = Regex::new(pattern)
                .map_err(|e| PipelineError::Config(format!("regex_extract pattern 无效: {e}")))?;
            let groups = get_groups_arg(args, "groups")?;
            Ok(CompiledAction::RegexExtract { pattern: re, groups })
        }
        "if_else" => {
            let condition = a
                .condition
                .clone()
                .ok_or_else(|| PipelineError::Config("if_else 缺少 condition".into()))?;
            let then_value = a
                .then_value
                .clone()
                .ok_or_else(|| PipelineError::Config("if_else 缺少 then_value".into()))?;
            let else_value = a
                .else_value
                .clone()
                .ok_or_else(|| PipelineError::Config("if_else 缺少 else_value".into()))?;
            Ok(CompiledAction::IfElse {
                condition,
                then_value,
                else_value,
            })
        }
        "switch" => {
            let cases = a
                .cases
                .clone()
                .ok_or_else(|| PipelineError::Config("switch 缺少 cases".into()))?;
            Ok(CompiledAction::Switch {
                cases,
                default: a.default.clone(),
            })
        }
        other => Err(PipelineError::Config(format!("未知 transform 动作: {other}"))),
    }
}

// ── 参数提取 ──

fn get_str_arg<'a>(args: Option<&'a HashMap<String, serde_yaml::Value>>, key: &str) -> Result<&'a str, PipelineError> {
    args.and_then(|m| m.get(key))
        .and_then(|v| v.as_str())
        .ok_or_else(|| PipelineError::Config(format!("transform 缺少参数: {key}")))
}

fn get_usize_arg(args: Option<&HashMap<String, serde_yaml::Value>>, key: &str) -> Result<usize, PipelineError> {
    args.and_then(|m| m.get(key))
        .and_then(|v| v.as_u64().map(|n| n as usize))
        .ok_or_else(|| PipelineError::Config(format!("transform 缺少数值参数: {key}")))
}

fn get_list_arg(args: Option<&HashMap<String, serde_yaml::Value>>, key: &str) -> Result<Vec<String>, PipelineError> {
    args.and_then(|m| m.get(key))
        .and_then(|v| v.as_sequence())
        .map(|seq| seq.iter().filter_map(|v| v.as_str().map(|s| s.to_string())).collect())
        .ok_or_else(|| PipelineError::Config(format!("transform 缺少列表参数: {key}")))
}

fn get_groups_arg(args: Option<&HashMap<String, serde_yaml::Value>>, key: &str) -> Result<Vec<RegexGroup>, PipelineError> {
    args.and_then(|m| m.get(key))
        .and_then(|v| v.as_sequence())
        .map(|seq| {
            seq.iter()
                .filter_map(|v| {
                    let name = v.get("name")?.as_str()?.to_string();
                    let index = v.get("index").and_then(|i| i.as_u64()).unwrap_or(0) as usize;
                    Some(RegexGroup { name, index })
                })
                .collect()
        })
        .ok_or_else(|| PipelineError::Config(format!("transform 缺少 groups 参数: {key}")))
}
