//! transform explode 辅助函数：JSON / XML 解析。
//!
//! 从 transform.rs 提取，减少主文件行数。

use polars::prelude::*;
use elephant_interface::config::TransformAction;
use elephant_interface::error::PipelineError;
use serde_json;

/// 构建 explode 的 list 列表达式（delimiter / json / xml）。
pub(crate) fn build_explode_list_expr(col_name: &str, action: &TransformAction, out_name: &str) -> Result<Vec<Expr>, PipelineError> {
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

/// 解析 JSON 数组，返回 Polars List Series（分隔符为 \x1e）。
pub(crate) fn explode_json_array(col: Column, path: &str) -> PolarsResult<Option<Column>> {
    let s = col.as_materialized_series();
    let name = s.name().clone();
    let ca = s.str()?;
    let p = path.to_string();

    let out: StringChunked = ca.apply_into_string_amortized(|val, buf| {
        if val.is_empty() {
            return;
        }
        let root: Option<serde_json::Value> = serde_json::from_str(val).ok();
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

/// 查找 JSON 路径对应的节点。
fn json_nested_value_find(root: &serde_json::Value, path: &str) -> Option<serde_json::Value> {
    let mut cur = root;
    for part in path.split('.') {
        cur = cur.get(part)?;
    }
    Some(cur.clone())
}

/// 提取 XML 重复标签内容，返回 Polars List Series（分隔符为 \x1e）。
pub(crate) fn explode_xml_repeated(col: Column, tag: &str) -> PolarsResult<Option<Column>> {
    let s = col.as_materialized_series();
    let name = s.name().clone();
    let ca = s.str()?;
    let t = tag.to_string();

    let out: StringChunked = ca.apply_into_string_amortized(|val, buf| {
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
