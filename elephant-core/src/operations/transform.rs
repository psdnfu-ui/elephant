//! transform 操作：对指定列执行脚本变换。
//!
//! 支持的动作：
//! - `md5` / `sha256`：哈希（hex 字符串）
//! - `uppercase` / `lowercase` / `trim`：字符串处理
//! - `replace`：字符串替换（args: pattern, replacement）
//! - `substring`：截取子串（args: start, length）
//! - `concat`：拼接多列（args: columns, separator）
//! - `if_else`：条件判断（condition + then_value + else_value）
//! - `switch`：多分支匹配（cases + default）
//! - `format`：列格式化（数字/日期/字符串模板）
//! - `split`：一列拆多列（delimiter 分隔 / json 解析）
//!
//! 两种使用模式：
//! - **单动作**：`action: "md5"`（向后兼容）
//! - **多动作管道**：`actions: [{ action: "trim" }, { action: "lowercase" }, { action: "md5" }]`

use polars::prelude::*;
use std::borrow::Cow;

use elephant_interface::config::{Step, TransformAction, TransformDef};
use crate::context::{Context, Dataset};
use elephant_interface::error::PipelineError;

/// 构建单个或多个 Polars 表达式（大多数 action 返回 1 个，split 返回多个）。
fn build_action_exprs(
    col_name: &str,
    action: &TransformAction,
    out_name: &str,
) -> Result<Vec<Expr>, PipelineError> {
    let col_expr = col(col_name);

    let exprs = match action.action.as_str() {
        "md5" => vec![col_expr.map(
            |s: Column| md5_column(s),
            GetOutput::from_type(DataType::String),
        ).alias(out_name)],

        "sha256" => vec![col_expr.map(
            |s: Column| sha256_column(s),
            GetOutput::from_type(DataType::String),
        ).alias(out_name)],

        "uppercase" => vec![col_expr.str().to_uppercase().alias(out_name)],

        "lowercase" => vec![col_expr.str().to_lowercase().alias(out_name)],

        "trim" => vec![col_expr
            .str().strip_chars_start(lit(" "))
            .str().strip_chars_end(lit(" "))
            .alias(out_name)],

        "replace" => {
            let (pattern, replacement, is_regex) = parse_replace_args(action)?;
            vec![col_expr.str().replace(lit(pattern), lit(replacement), !is_regex).alias(out_name)]
        }

        "substring" => {
            let (start, len) = parse_substring_args(action)?;
            vec![col_expr.str().slice(lit(start), lit(len)).alias(out_name)]
        }

        "concat" => {
            let (cols, sep) = parse_concat_args(action)?;
            let mut iter = cols.iter();
            let first = col(iter.next().unwrap().as_str());
            let mut expr = first;
            for c in iter {
                expr = expr + lit(sep.as_str()) + col(c.as_str());
            }
            vec![expr.alias(out_name)]
        }

        "if_else" => vec![build_if_else_expr_from_action(action)?.alias(out_name)],

        "switch" => vec![build_switch_expr_from_action(col_name, action)?.alias(out_name)],

        "format" => vec![build_format_expr(col_name, action)?.alias(out_name)],

        "split" => build_split_exprs(col_name, action)?,

        "regex_extract" => build_regex_extract_exprs(col_name, action)?,

        "explode" => build_explode_list_expr(col_name, action, out_name)?,

        other => {
            return Err(PipelineError::UnsupportedOperation(format!(
                "未知 transform action: '{}'",
                other
            )))
        }
    };

    Ok(exprs)
}

/// 兼容旧版 TransformDef（单动作模式）。
fn build_legacy_transform_exprs(tf: &TransformDef) -> Result<Vec<Expr>, PipelineError> {
    let out_name = tf.alias.clone().unwrap_or_else(|| tf.column.clone());
    let action = TransformAction {
        action: tf.action.clone(),
        args: tf.args.clone(),
        condition: tf.condition.clone(),
        then_value: tf.then_value.clone(),
        else_value: tf.else_value.clone(),
        cases: tf.cases.clone(),
        default: tf.default.clone(),
    };
    build_action_exprs(&tf.column, &action, &out_name)
}

/// 将多个表达式逐列应用到 LazyFrame（用于非 explode 操作）。
fn apply_exprs(lf: LazyFrame, exprs: &[Expr]) -> LazyFrame {
    let mut result = lf;
    for expr in exprs {
        result = result.with_column(expr.clone());
    }
    result
}

/// 流式构建 transform LazyFrame（不 collect，供 FileSet 并行路径使用）。
///
/// 将 step 中的 transforms 逐条应用到 lf 上，返回包含所有新列的 LazyFrame。
/// 如果 step 指定了 select_columns，在返回前执行列筛选。
pub fn build_streaming_lf(lf: LazyFrame, step: &Step) -> Result<LazyFrame, PipelineError> {
    let transforms = step
        .transforms
        .as_ref()
        .ok_or_else(|| PipelineError::MissingField(
            "transform 操作缺少 transforms 字段".into(),
        ))?;

    let mut result = lf;
    for tf in transforms {
        result = apply_transform_tf(result, tf)?;
    }

    // apply select_columns if specified
    if let Some(ref cols) = step.select_columns {
        let exprs: Vec<Expr> = cols.iter().map(|c| col(c.as_str())).collect();
        result = result.select(&exprs);
    }

    Ok(result)
}

/// 执行 transform 操作步骤。
/// 统一处理单动作和多动作管道，支持 explode 与其他 action 混合串联。
pub fn execute(step: &Step, ctx: &mut Context) -> Result<(), PipelineError> {
    let transforms = step
        .transforms
        .as_ref()
        .ok_or_else(|| PipelineError::MissingField(
            "transform 操作缺少 transforms 字段".into(),
        ))?;

    let input = ctx.resolve_input(step.input.as_deref())?;

    match input {
        Dataset::Eager(df) => {
            let mut lf = df.clone().lazy();
            for tf in transforms {
                lf = apply_transform_tf(lf, tf)?;
            }
            let result = lf.collect()?;
            let alias = step.alias.clone().unwrap_or_else(|| "transformed".into());
            ctx.store(alias, Dataset::Eager(result));
        }
        Dataset::Lazy(lf) => {
            let mut result = lf.clone();
            for tf in transforms {
                result = apply_transform_tf(result, tf)?;
            }
            let alias = step.alias.clone().unwrap_or_else(|| "transformed".into());
            ctx.store(alias, Dataset::Lazy(result));
        }
    }

    Ok(())
}

/// 应用单个 TransformDef 到 LazyFrame（支持 actions 管道和单 action）。
fn apply_transform_tf(lf: LazyFrame, tf: &TransformDef) -> Result<LazyFrame, PipelineError> {
    if let Some(ref actions) = tf.actions {
        if !actions.is_empty() {
            return apply_action_pipeline(lf, tf, actions);
        }
    }
    if !tf.action.is_empty() {
        return apply_single_action(lf, tf);
    }
    Ok(lf)
}

/// 处理多动作管道：按序执行，explode 特殊处理。
fn apply_action_pipeline(
    mut lf: LazyFrame,
    tf: &TransformDef,
    actions: &[TransformAction],
) -> Result<LazyFrame, PipelineError> {
    let final_alias = tf.alias.clone().unwrap_or_else(|| tf.column.clone());
    let mut col_name = tf.column.clone();

    for (i, action) in actions.iter().enumerate() {
        let is_last = i == actions.len() - 1;
        let out_name = if is_last { final_alias.clone() } else { format!("_pipe_{}_{}", tf.column, i) };

        if action.action == "explode" {
            let exprs = build_explode_list_expr(&col_name, action, &out_name)?;
            for expr in exprs {
                lf = lf.with_column(expr.clone());
                lf = lf.explode([col(out_name.as_str())]);
            }
        } else {
            let exprs = build_action_exprs(&col_name, action, &out_name)?;
            lf = apply_exprs(lf, &exprs);
        }
        col_name = out_name;
    }
    Ok(lf)
}

/// 处理单 action（向后兼容）。
fn apply_single_action(lf: LazyFrame, tf: &TransformDef) -> Result<LazyFrame, PipelineError> {
    let out_name = tf.alias.clone().unwrap_or_else(|| tf.column.clone());
    let col_name = tf.column.clone();

    if tf.action == "explode" {
        let wrapper = TransformAction {
            action: "explode".into(),
            args: tf.args.clone(),
            condition: None, then_value: None, else_value: None,
            cases: None, default: None,
        };
        let exprs = build_explode_list_expr(&col_name, &wrapper, &out_name)?;
        let mut result = lf;
        for expr in exprs {
            result = result.with_column(expr.clone());
            result = result.explode([col(out_name.as_str())]);
        }
        return Ok(result);
    }

    let exprs = build_legacy_transform_exprs(tf)?;
    Ok(apply_exprs(lf, &exprs))
}

// ── explode helpers ──

/// 构建 explode 的 list 列表达式（delimiter / json / xml）。
fn build_explode_list_expr(col_name: &str, action: &TransformAction, out_name: &str) -> Result<Vec<Expr>, PipelineError> {
    let args = action.args.as_ref().ok_or_else(|| {
        PipelineError::MissingField("explode 需要 args".into())
    })?;
    let method = args.get("method").and_then(|v| v.as_str()).unwrap_or("delimiter");

    match method {
        "delimiter" => {
            let sep = args.get("separator").and_then(|v| v.as_str()).unwrap_or(",");
            Ok(vec![col(col_name).str().split(lit(sep)).alias(out_name)])
        }
        "json" => {
            let path = args.get("path").and_then(|v| v.as_str()).map(|s| s.to_string());
            let p = path.unwrap_or_default();
            Ok(vec![col(col_name).map(
                move |s: Column| explode_json_array(s, &p),
                GetOutput::from_type(DataType::String),
            ).str().split(lit("\x1e")).alias(out_name)])
        }
        "xml" => {
            let tag = args.get("tag").and_then(|v| v.as_str()).map(|s| s.to_string()).unwrap_or_default();
            Ok(vec![col(col_name).map(
                move |s: Column| explode_xml_repeated(s, &tag),
                GetOutput::from_type(DataType::String),
            ).str().split(lit("\x1e")).alias(out_name)])
        }
        other => Err(PipelineError::UnsupportedOperation(format!(
            "explode method 不支持: '{}'，支持 delimiter / json / xml", other
        ))),
    }
}

/// 解析 JSON 数组，返回 Polars List Series。
fn explode_json_array(col: Column, path: &str) -> PolarsResult<Option<Column>> {
    let s = col.as_materialized_series();
    let name = s.name().clone();
    let ca = s.str()?;
    let p = path.to_string();

    let out: StringChunked = ca.apply_into_string_amortized(|val, buf| {
        // 空字符串：无效输入，保留行（空元素，split 后为 [""]）
        if val.is_empty() {
            return;
        }
        let root: Option<serde_json::Value> = serde_json::from_str(val).ok();
        // 解析失败：无效 JSON，保留行
        let root = match root {
            Some(r) => r,
            None => return,
        };
        let arr = if p.is_empty() {
            Some(root)
        } else {
            json_nested_value_find(&root, &p)
        };
        if let Some(serde_json::Value::Array(items)) = arr {
            for (i, item) in items.iter().enumerate() {
                if i > 0 { buf.push('\x1e'); }
                match item {
                    serde_json::Value::String(s) => buf.push_str(s),
                    other => { let s = other.to_string(); buf.push_str(&s); }
                }
            }
        }
    });

    Ok(Some(Column::new(name, out.into_series())))
}

/// 查找 JSON 路径对应的节点（用于数组路径，如 "data.items"）。
fn json_nested_value_find(root: &serde_json::Value, path: &str) -> Option<serde_json::Value> {
    let mut cur = root;
    for part in path.split('.') {
        cur = cur.get(part)?;
    }
    Some(cur.clone())
}

/// 提取 XML 重复标签内容，返回 Polars List Series。
fn explode_xml_repeated(col: Column, tag: &str) -> PolarsResult<Option<Column>> {
    let s = col.as_materialized_series();
    let name = s.name().clone();
    let ca = s.str()?;
    let t = tag.to_string();

    let out: StringChunked = ca.apply_into_string_amortized(|val, buf| {
        // 空字符串：无匹配标签，保留行（空元素，split 后为 [""]）
        if val.is_empty() {
            return;
        }
        let open = format!("<{}>", t);
        let close = format!("</{}>", t);
        let mut rest = val;
        let mut first = true;
        while let Some(start) = rest.find(&open) {
            let inner_start = start + open.len();
            if let Some(end) = rest[inner_start..].find(&close) {
                if !first { buf.push('\x1e'); }
                first = false;
                buf.push_str(rest[inner_start..inner_start + end].trim());
                rest = &rest[inner_start + end + close.len()..];
            } else {
                break;
            }
        }
    });

    Ok(Some(Column::new(name, out.into_series())))
}

// ── split helpers ──

/// 构建 regex_extract 表达式，返回多个新列。
fn build_regex_extract_exprs(col_name: &str, action: &TransformAction) -> Result<Vec<Expr>, PipelineError> {
    let args = action.args.as_ref().ok_or_else(|| {
        PipelineError::MissingField("regex_extract 需要 args".into())
    })?;
    let pattern = args.get("pattern").and_then(|v| v.as_str()).ok_or_else(|| {
        PipelineError::MissingField("regex_extract 需要 pattern".into())
    })?;
    let groups: Vec<(String, usize)> = args
        .get("groups")
        .and_then(|v| v.as_sequence())
        .map(|seq| {
            seq.iter()
                .filter_map(|item| {
                    let name = item.get("name").and_then(|v| v.as_str()).map(|s| s.to_string());
                    let index = item.get("index").and_then(|v| v.as_u64()).map(|n| n as usize);
                    match (name, index) {
                        (Some(n), Some(i)) => Some((n, i)),
                        _ => None,
                    }
                })
                .collect()
        })
        .ok_or_else(|| PipelineError::MissingField("regex_extract 需要 groups".into()))?;

    let exprs: Vec<Expr> = groups
        .iter()
        .map(|(name, idx)| {
            col(col_name)
                .str()
                .extract(lit(pattern), *idx)
                .alias(name.as_str())
        })
        .collect();
    Ok(exprs)
}

/// 构建 split 表达式，返回多个新列。
fn build_split_exprs(col_name: &str, action: &TransformAction) -> Result<Vec<Expr>, PipelineError> {
    let args = action.args.as_ref().ok_or_else(|| {
        PipelineError::MissingField("split 需要 args".into())
    })?;
    let method = args.get("method").and_then(|v| v.as_str()).unwrap_or("delimiter");

    match method {
        "delimiter" => build_delimiter_split(col_name, action),
        "json" => build_json_split(col_name, action),
        "xml" => build_xml_split(col_name, action),
        other => Err(PipelineError::UnsupportedOperation(format!(
            "split method 不支持: '{}'，支持 delimiter / json / xml",
            other
        ))),
    }
}

/// 分隔符拆分。
fn build_delimiter_split(col_name: &str, action: &TransformAction) -> Result<Vec<Expr>, PipelineError> {
    let args = action.args.as_ref().unwrap();
    let separator = args.get("separator").and_then(|v| v.as_str()).unwrap_or(",");
    let fields: Vec<String> = args
        .get("fields")
        .and_then(|v| v.as_sequence())
        .map(|seq| seq.iter().filter_map(|v| v.as_str().map(|s| s.to_string())).collect())
        .ok_or_else(|| PipelineError::MissingField("split delimiter 需要 fields".into()))?;

    let split_list = col(col_name).str().split(lit(separator));
    let exprs: Vec<Expr> = fields
        .iter()
        .enumerate()
        .map(|(i, name)| {
            split_list.clone().list().get(lit(i as i64), true).alias(name.as_str())
        })
        .collect();
    Ok(exprs)
}

/// JSON 解析拆分（支持嵌套路径：user.address.city）。
fn build_json_split(col_name: &str, action: &TransformAction) -> Result<Vec<Expr>, PipelineError> {
    let args = action.args.as_ref().unwrap();
    let keys: Vec<String> = args
        .get("keys")
        .and_then(|v| v.as_sequence())
        .map(|seq| seq.iter().filter_map(|v| v.as_str().map(|s| s.to_string())).collect())
        .ok_or_else(|| PipelineError::MissingField("split json 需要 keys".into()))?;

    let exprs: Vec<Expr> = keys
        .iter()
        .map(|key| {
            let k = key.clone();
            col(col_name).map(
                move |s: Column| {
                    let s = s.as_materialized_series();
                    let ca = s.str()?;
                    let out_name = k.clone();
                    let out: StringChunked = ca.apply_values(|val| {
                        let parsed = serde_json::from_str(val).ok();
                        Cow::Owned(json_nested_value(&parsed, &k))
                    });
                    Ok(Some(Column::new(out_name.into(), out.into_series())))
                },
                GetOutput::from_type(DataType::String),
            )
        })
        .collect();

    Ok(exprs)
}

/// 按 `.` 分隔路径递归访问 JSON 嵌套值。
fn json_nested_value(root: &Option<serde_json::Value>, path: &str) -> String {
    let mut cur = match root {
        Some(v) => v,
        None => return String::new(),
    };
    for part in path.split('.') {
        cur = match cur.get(part) {
            Some(v) => v,
            None => return String::new(),
        };
    }
    match cur {
        serde_json::Value::String(s) => s.clone(),
        serde_json::Value::Null => String::new(),
        other => other.to_string(),
    }
}

/// XML 解析拆分（支持嵌套标签：user.address.city）。
fn build_xml_split(col_name: &str, action: &TransformAction) -> Result<Vec<Expr>, PipelineError> {
    let args = action.args.as_ref().unwrap();
    let keys: Vec<String> = args
        .get("keys")
        .and_then(|v| v.as_sequence())
        .map(|seq| seq.iter().filter_map(|v| v.as_str().map(|s| s.to_string())).collect())
        .ok_or_else(|| PipelineError::MissingField("split xml 需要 keys".into()))?;

    let exprs: Vec<Expr> = keys
        .iter()
        .map(|key| {
            let k = key.clone();
            col(col_name).map(
                move |s: Column| {
                    let s = s.as_materialized_series();
                    let ca = s.str()?;
                    let out_name = k.clone();
                    let out: StringChunked = ca.apply_values(|val| {
                        Cow::Owned(xml_nested_value(val, &k))
                    });
                    Ok(Some(Column::new(out_name.into(), out.into_series())))
                },
                GetOutput::from_type(DataType::String),
            )
        })
        .collect();

    Ok(exprs)
}

/// 按 `.` 分隔标签路径递归提取 XML 内容。
fn xml_nested_value(xml: &str, path: &str) -> String {
    let mut cur = xml.to_string();
    for tag in path.split('.') {
        let open = format!("<{}>", tag);
        let close = format!("</{}>", tag);
        if let Some(start) = cur.find(&open) {
            let inner_start = start + open.len();
            if let Some(end) = cur[inner_start..].find(&close) {
                cur = cur[inner_start..inner_start + end].to_string();
                continue;
            }
        }
        // 尝试自闭合标签 <tag />
        let self_close = format!("<{}/>", tag);
        let self_close2 = format!("<{} />", tag);
        if cur.contains(&self_close) || cur.contains(&self_close2) {
            return String::new();
        }
        return String::new();
    }
    cur.trim().to_string()
}

// ── hash helpers ──

fn md5_column(col: Column) -> PolarsResult<Option<Column>> {
    let s = col.as_materialized_series();
    let name = s.name().clone();
    let ca = s.str()?;
    let out: StringChunked = ca.apply_values(|val| Cow::Owned(format!("{:x}", md5::compute(val))));
    Ok(Some(Column::new(name, out.into_series())))
}

fn sha256_column(col: Column) -> PolarsResult<Option<Column>> {
    use sha2::{Digest, Sha256};
    let s = col.as_materialized_series();
    let name = s.name().clone();
    let ca = s.str()?;
    let out: StringChunked = ca.apply_values(|val| {
        let mut hasher = Sha256::new();
        hasher.update(val.as_bytes());
        Cow::Owned(format!("{:x}", hasher.finalize()))
    });
    Ok(Some(Column::new(name, out.into_series())))
}

// ── arg parsers ──

fn parse_replace_args(action: &TransformAction) -> Result<(String, String, bool), PipelineError> {
    let args = action.args.as_ref().ok_or_else(|| {
        PipelineError::MissingField("replace 需要 args".into())
    })?;
    let pattern = args.get("pattern").and_then(|v| v.as_str()).unwrap_or("").to_string();
    let replacement = args.get("replacement").and_then(|v| v.as_str()).unwrap_or("").to_string();
    // regex: true → 正则模式（默认），false → 字面量模式
    let is_regex = args
        .get("regex")
        .map(|v| v.as_bool().unwrap_or(true))
        .unwrap_or(true);
    Ok((pattern, replacement, is_regex))
}

fn parse_substring_args(action: &TransformAction) -> Result<(i64, u64), PipelineError> {
    let args = action.args.as_ref().ok_or_else(|| {
        PipelineError::MissingField("substring 需要 args".into())
    })?;
    let start = args.get("start").and_then(|v| v.as_i64()).unwrap_or(0);
    let len = args.get("length").and_then(|v| v.as_u64()).unwrap_or(1);
    Ok((start, len))
}

fn parse_concat_args(action: &TransformAction) -> Result<(Vec<String>, String), PipelineError> {
    let args = action.args.as_ref().ok_or_else(|| {
        PipelineError::MissingField("concat 需要 args".into())
    })?;
    let columns: Vec<String> = args
        .get("columns")
        .and_then(|v| v.as_sequence())
        .map(|seq| seq.iter().filter_map(|v| v.as_str().map(|s| s.to_string())).collect())
        .unwrap_or_default();
    let separator = args.get("separator").and_then(|v| v.as_str()).unwrap_or(" ").to_string();
    Ok((columns, separator))
}

// ── if_else / switch ──

fn build_if_else_expr_from_action(action: &TransformAction) -> Result<Expr, PipelineError> {
    let cond = action.condition.as_ref().ok_or_else(|| {
        PipelineError::MissingField("if_else 需要 condition".into())
    })?;
    let then_val = action.then_value.as_ref().ok_or_else(|| {
        PipelineError::MissingField("if_else 需要 then_value".into())
    })?;
    let else_val = action.else_value.as_ref().ok_or_else(|| {
        PipelineError::MissingField("if_else 需要 else_value".into())
    })?;
    let cond_expr = build_condition_expr(cond)?;
    let then_expr = yaml_value_to_lit(then_val)?;
    let else_expr = yaml_value_to_lit(else_val)?;
    Ok(when(cond_expr).then(then_expr).otherwise(else_expr))
}

fn build_switch_expr_from_action(col_name: &str, action: &TransformAction) -> Result<Expr, PipelineError> {
    let cases = action.cases.as_ref().ok_or_else(|| {
        PipelineError::MissingField("switch 需要 cases".into())
    })?;
    if cases.is_empty() {
        return Err(PipelineError::Operation("switch cases 列表为空".into()));
    }
    let default_val = action.default.as_ref().unwrap_or(&serde_yaml::Value::Null);
    let mut acc = elephant_interface::types::yaml_value_to_lit(default_val);
    for case in cases.iter().rev() {
        let cond = col(col_name).eq(elephant_interface::types::yaml_value_to_lit(&case.when));
        let then_val = elephant_interface::types::yaml_value_to_lit(&case.then);
        acc = when(cond).then(then_val).otherwise(acc);
    }
    Ok(acc)
}

fn build_condition_expr(rule: &elephant_interface::config::ConditionRule) -> Result<Expr, PipelineError> {
    let col_expr = col(rule.column.as_str());
    let lit = elephant_interface::types::yaml_value_to_lit(&rule.value);
    let expr = match rule.op.as_str() {
        "eq" => col_expr.eq(lit), "neq" => col_expr.neq(lit),
        "gt" => col_expr.gt(lit), "gte" => col_expr.gt_eq(lit),
        "lt" => col_expr.lt(lit), "lte" => col_expr.lt_eq(lit),
        other => return Err(PipelineError::UnsupportedOperation(format!("不支持操作符: '{}'", other))),
    };
    Ok(expr)
}

// ── format ──

fn build_format_expr(col_name: &str, action: &TransformAction) -> Result<Expr, PipelineError> {
    let args = action.args.as_ref();
    let tmpl = args.and_then(|a| a.get("template")).and_then(|v| v.as_str()).map(|s| s.to_string());
    let date_fmt = args.and_then(|a| a.get("date_format")).and_then(|v| v.as_str()).map(|s| s.to_string());
    let precision = args.and_then(|a| a.get("precision")).and_then(|v| v.as_u64()).map(|p| p as usize);
    let style = args.and_then(|a| a.get("style")).and_then(|v| v.as_str()).unwrap_or("decimal");
    let prefix = args.and_then(|a| a.get("prefix")).and_then(|v| v.as_str()).unwrap_or("").to_string();
    let suffix = args.and_then(|a| a.get("suffix")).and_then(|v| v.as_str()).unwrap_or("").to_string();

    if let Some(ref df) = date_fmt {
        return Ok(col(col_name).dt().strftime(df.as_str()));
    }

    if precision.is_some() || matches!(style, "decimal" | "scientific" | "currency") || !prefix.is_empty() || !suffix.is_empty() {
        let prec = precision.unwrap_or(2);
        let style_str = style.to_string();
        let pfx = prefix;
        let sfx = suffix;
        return Ok(col(col_name).map(
            move |s: Column| {
                let s = s.as_materialized_series();
                let name = s.name().clone();
                let ca = s.cast(&DataType::Float64)?;
                let ca_f64 = ca.f64()?;
                let formatted: Vec<Option<String>> = ca_f64.iter()
                    .map(|opt| opt.map(|val| {
                        let f = match style_str.as_str() {
                            "scientific" => format!("{:.prec$e}", val, prec=prec),
                            "currency" => format!("¥{:.prec$}", val, prec=prec),
                            _ => format!("{:.prec$}", val, prec=prec),
                        };
                        format!("{pfx}{f}{sfx}")
                    })).collect();
                let str_values: Vec<Option<&str>> = formatted.iter().map(|o| o.as_deref()).collect();
                let out = StringChunked::from_iter(str_values);
                Ok(Some(Column::new(name, out.into_series())))
            },
            GetOutput::from_type(DataType::String),
        ));
    }

    if let Some(ref t) = tmpl {
        let t_clone = t.clone();
        return Ok(col(col_name).map(
            move |s: Column| {
                let s = s.as_materialized_series();
                let name = s.name().clone();
                let ca = s.str()?;
                let out: StringChunked = ca.apply_values(|val| Cow::Owned(t_clone.replace("{value}", val)));
                Ok(Some(Column::new(name, out.into_series())))
            },
            GetOutput::from_type(DataType::String),
        ));
    }

    Err(PipelineError::MissingField("format 需要 args.precision / args.date_format / args.template".into()))
}

// ── value to lit ──

fn yaml_value_to_lit(value: &serde_yaml::Value) -> Result<Expr, PipelineError> {
    match value {
        serde_yaml::Value::String(s) => {
            if let Some(col_name) = s.strip_prefix('$') {
                Ok(col(col_name))
            } else {
                Ok(lit(s.as_str()))
            }
        }
        serde_yaml::Value::Number(n) => {
            if let Some(i) = n.as_i64() { Ok(lit(i)) }
            else if let Some(f) = n.as_f64() { Ok(lit(f)) }
            else { Err(PipelineError::UnsupportedConditionValue(format!("无法转换数字: {}", n))) }
        }
        serde_yaml::Value::Bool(b) => Ok(lit(*b)),
        serde_yaml::Value::Null => Ok(lit(NULL)),
        other => Err(PipelineError::UnsupportedConditionValue(format!("不支持值类型: {:?}", other))),
    }
}
