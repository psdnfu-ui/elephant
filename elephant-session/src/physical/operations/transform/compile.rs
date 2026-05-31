//! TransformDef → CompiledTransform 编译模块。

use std::collections::HashMap;
use std::sync::Arc;

use jsonpath_rust::JsonPath;
use regex::Regex;
use sxd_xpath::Factory;

use elephant_common::error::PipelineError;
use elephant_common::config::{CaseDef, ConditionRule, TransformAction, TransformDef};

/// Transform 执行路径（编译期确定，避免 pipeline 多次扫描 actions）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransformKind {
    Scalar,
    Explode,
    RegexExtract,
    RegexReplace,
    RegexExplode,
    JsonExtract,
    JsonExplode,
    XmlExtract,
    XmlExplode,
}

/// 预编译后的单个 transform。
#[derive(Clone)]
pub struct CompiledTransform {
    pub column: String,
    pub alias: Option<String>,
    pub actions: Vec<CompiledAction>,
    pub kind: TransformKind,
}

#[derive(Clone)]
pub struct RegexGroup {
    pub name: String,
    pub index: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum XmlOutputMode {
    Text,
    Xml,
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
    RegexReplace { pattern: Regex, replacement: String },
    RegexExplode { pattern: Regex, group_index: usize },
    JsonExtract { path: Arc<JsonPath> },
    JsonExplode { path: Arc<JsonPath> },
    XmlExtract { path: String, mode: XmlOutputMode },
    XmlExplode { path: String, mode: XmlOutputMode },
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
        actions: actions.clone(),
        kind: resolve_transform_kind(&actions),
    })
}

fn resolve_transform_kind(actions: &[CompiledAction]) -> TransformKind {
    match actions.last() {
        Some(CompiledAction::JsonExplode { .. }) => TransformKind::JsonExplode,
        Some(CompiledAction::XmlExplode { .. }) => TransformKind::XmlExplode,
        Some(CompiledAction::RegexExplode { .. }) => TransformKind::RegexExplode,
        Some(CompiledAction::Explode { .. }) => TransformKind::Explode,
        Some(CompiledAction::RegexExtract { .. }) => TransformKind::RegexExtract,
        Some(CompiledAction::RegexReplace { .. }) => TransformKind::RegexReplace,
        Some(CompiledAction::JsonExtract { .. }) => TransformKind::JsonExtract,
        Some(CompiledAction::XmlExtract { .. }) => TransformKind::XmlExtract,
        Some(_) | None => TransformKind::Scalar,
    }
}

fn compile_actions(acts: &[TransformAction]) -> Result<Vec<CompiledAction>, PipelineError> {
    acts.iter().map(compile_action).collect()
}

fn compile_action(a: &TransformAction) -> Result<CompiledAction, PipelineError> {
    let args = a.args.as_ref();
    match a.action.as_str() {
        "md5" => Ok(CompiledAction::Md5),
        "sha256" => Ok(CompiledAction::Sha256),
        "uppercase" => Ok(CompiledAction::Uppercase),
        "lowercase" => Ok(CompiledAction::Lowercase),
        "trim" => Ok(CompiledAction::Trim),
        "replace" => {
            let pattern = get_str_arg(args, "pattern")?;
            let replacement = get_str_arg(args, "replacement").unwrap_or("");
            let re = Regex::new(pattern)
                .map_err(|e| PipelineError::Config(format!("replace pattern 无效: {e}")))?;
            Ok(CompiledAction::Replace {
                pattern: re,
                replacement: replacement.to_string(),
            })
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
            let groups = optional_groups_arg(args, "groups").unwrap_or_else(|| {
                derive_groups_from_pattern(&re)
            });
            Ok(CompiledAction::RegexExtract {
                pattern: re,
                groups,
            })
        }
        "regex_replace" => {
            let pattern = get_str_arg(args, "pattern")?;
            let replacement = get_str_arg(args, "replacement").unwrap_or("");
            let re = Regex::new(pattern)
                .map_err(|e| PipelineError::Config(format!("regex_replace pattern 无效: {e}")))?;
            Ok(CompiledAction::RegexReplace {
                pattern: re,
                replacement: replacement.to_string(),
            })
        }
        "regex_explode" => {
            let pattern = get_str_arg(args, "pattern")?;
            let re = Regex::new(pattern)
                .map_err(|e| PipelineError::Config(format!("regex_explode pattern 无效: {e}")))?;
            let group_index = get_usize_arg(args, "group").unwrap_or(0);
            Ok(CompiledAction::RegexExplode {
                pattern: re,
                group_index,
            })
        }
        "json_extract" => {
            let path_str = get_str_arg(args, "path")?;
            Ok(CompiledAction::JsonExtract {
                path: compile_json_path(path_str)?,
            })
        }
        "json_explode" => {
            let path_str = get_str_arg(args, "path")?;
            Ok(CompiledAction::JsonExplode {
                path: compile_json_path(path_str)?,
            })
        }
        "xml_extract" => {
            let path = get_str_arg(args, "path")?.to_string();
            let mode = parse_xml_mode(args);
            validate_xml_xpath(&path)?;
            Ok(CompiledAction::XmlExtract { path, mode })
        }
        "xml_explode" => {
            let path = get_str_arg(args, "path")?.to_string();
            let mode = parse_xml_mode(args);
            validate_xml_xpath(&path)?;
            Ok(CompiledAction::XmlExplode { path, mode })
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

fn compile_json_path(path: &str) -> Result<Arc<JsonPath>, PipelineError> {
    JsonPath::try_from(path)
        .map(Arc::new)
        .map_err(|e| PipelineError::Config(format!("无效 JSONPath '{path}': {e}")))
}

pub(crate) fn compile_xml_xpath(path: &str) -> Result<Arc<sxd_xpath::XPath>, PipelineError> {
    let factory = Factory::new();
    factory
        .build(path)
        .map_err(|e| PipelineError::Config(format!("无效 XPath '{path}': {e}")))?
        .map(Arc::new)
        .ok_or_else(|| PipelineError::Config(format!("无效 XPath '{path}'")))
}

fn validate_xml_xpath(path: &str) -> Result<(), PipelineError> {
    compile_xml_xpath(path).map(|_| ())
}

fn parse_xml_mode(args: Option<&HashMap<String, serde_yaml::Value>>) -> XmlOutputMode {
    args.and_then(|m| m.get("mode"))
        .and_then(|v| v.as_str())
        .map(|s| s.eq_ignore_ascii_case("xml"))
        .map(|is_xml| {
            if is_xml {
                XmlOutputMode::Xml
            } else {
                XmlOutputMode::Text
            }
        })
        .unwrap_or(XmlOutputMode::Text)
}

fn get_str_arg<'a>(
    args: Option<&'a HashMap<String, serde_yaml::Value>>,
    key: &str,
) -> Result<&'a str, PipelineError> {
    args.and_then(|m| m.get(key))
        .and_then(|v| v.as_str())
        .ok_or_else(|| PipelineError::Config(format!("transform 缺少参数: {key}")))
}

fn get_usize_arg(
    args: Option<&HashMap<String, serde_yaml::Value>>,
    key: &str,
) -> Result<usize, PipelineError> {
    args.and_then(|m| m.get(key))
        .and_then(|v| v.as_u64().map(|n| n as usize))
        .ok_or_else(|| PipelineError::Config(format!("transform 缺少数值参数: {key}")))
}

fn get_list_arg(
    args: Option<&HashMap<String, serde_yaml::Value>>,
    key: &str,
) -> Result<Vec<String>, PipelineError> {
    args.and_then(|m| m.get(key))
        .and_then(|v| v.as_sequence())
        .map(|seq| {
            seq.iter()
                .filter_map(|v| v.as_str().map(|s| s.to_string()))
                .collect()
        })
        .ok_or_else(|| PipelineError::Config(format!("transform 缺少列表参数: {key}")))
}

fn optional_groups_arg(
    args: Option<&HashMap<String, serde_yaml::Value>>,
    key: &str,
) -> Option<Vec<RegexGroup>> {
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
        .filter(|g: &Vec<RegexGroup>| !g.is_empty())
}

pub fn derive_groups_from_pattern(pattern: &Regex) -> Vec<RegexGroup> {
    let mut groups = Vec::new();
    for (index, name) in pattern.capture_names().enumerate() {
        if index == 0 {
            continue;
        }
        if let Some(name) = name {
            groups.push(RegexGroup {
                name: name.to_string(),
                index,
            });
        } else if groups.is_empty() {
            groups.push(RegexGroup {
                name: format!("g{index}"),
                index,
            });
        }
    }
    if groups.is_empty() {
        groups.push(RegexGroup {
            name: "g0".into(),
            index: 0,
        });
    }
    groups
}

#[cfg(test)]
mod kind_tests {
    use super::{compile_transforms, TransformKind};

    #[test]
    fn json_extract_then_explode_uses_explode_handler() {
        use elephant_common::config::{TransformAction, TransformDef};
        let def = TransformDef {
            column: "payload".into(),
            action: String::new(),
            actions: Some(vec![
                TransformAction {
                    action: "json_extract".into(),
                    args: Some({
                        let mut m = std::collections::HashMap::new();
                        m.insert("path".into(), serde_yaml::Value::String("$.items".into()));
                        m
                    }),
                    condition: None,
                    then_value: None,
                    else_value: None,
                    cases: None,
                    default: None,
                },
                TransformAction {
                    action: "explode".into(),
                    args: Some({
                        let mut m = std::collections::HashMap::new();
                        m.insert("delimiter".into(), serde_yaml::Value::String(",".into()));
                        m
                    }),
                    condition: None,
                    then_value: None,
                    else_value: None,
                    cases: None,
                    default: None,
                },
            ]),
            alias: Some("md5".into()),
            args: None,
            condition: None,
            then_value: None,
            else_value: None,
            cases: None,
            default: None,
        };
        let compiled = compile_transforms(&[def]).unwrap();
        assert_eq!(compiled[0].kind, TransformKind::Explode);
        assert_eq!(compiled[0].actions.len(), 2);
    }

    #[test]
    fn invalid_json_path_fails_at_compile() {
        use elephant_common::config::{TransformAction, TransformDef};
        let def = TransformDef {
            column: "payload".into(),
            action: String::new(),
            actions: Some(vec![TransformAction {
                action: "json_extract".into(),
                args: Some({
                    let mut m = std::collections::HashMap::new();
                    m.insert("path".into(), serde_yaml::Value::String("$[invalid".into()));
                    m
                }),
                condition: None,
                then_value: None,
                else_value: None,
                cases: None,
                default: None,
            }]),
            alias: None,
            args: None,
            condition: None,
            then_value: None,
            else_value: None,
            cases: None,
            default: None,
        };
        assert!(compile_transforms(&[def]).is_err());
    }

    #[test]
    fn invalid_xml_path_fails_at_compile() {
        use elephant_common::config::{TransformAction, TransformDef};
        let def = TransformDef {
            column: "doc".into(),
            action: String::new(),
            actions: Some(vec![TransformAction {
                action: "xml_extract".into(),
                args: Some({
                    let mut m = std::collections::HashMap::new();
                    m.insert("path".into(), serde_yaml::Value::String("//[bad".into()));
                    m
                }),
                condition: None,
                then_value: None,
                else_value: None,
                cases: None,
                default: None,
            }]),
            alias: None,
            args: None,
            condition: None,
            then_value: None,
            else_value: None,
            cases: None,
            default: None,
        };
        assert!(compile_transforms(&[def]).is_err());
    }
}
