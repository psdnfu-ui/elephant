//! XML XPath 提取与节点展开。

use std::sync::Arc;

use arrow::array::{Array, StringArray};
use arrow::record_batch::RecordBatch;
use sxd_document::dom::Element;
use sxd_document::parser;
use sxd_xpath::{Context, Value};

use elephant_common::error::PipelineError;

use crate::physical::operations::common::merge_string_column;

use super::actions::{apply_action, BatchContext};
use super::compile::{CompiledAction, CompiledTransform, XmlOutputMode};
use super::expand::{expand_batch_by_row_map, resolve_string_column};

pub fn apply_xml_extract(
    batch: &RecordBatch,
    ct: &CompiledTransform,
) -> Result<RecordBatch, PipelineError> {
    let (col_idx, string_arr) = resolve_string_column(batch, &ct.column)?;
    let (path, mode) = extract_xml_args(ct)?;
    let xpath = compile_xpath(&path)?;

    let pre_actions = pre_actions_without_xml(ct);
    let ctx = BatchContext { batch };
    let mut out_vals: Vec<Option<String>> = Vec::with_capacity(string_arr.len());

    for row in 0..string_arr.len() {
        let mut val = cell_string(string_arr, row);
        for action in &pre_actions {
            val = apply_action(action, &val, row, &ctx);
        }
        out_vals.push(match val {
            Some(ref s) => evaluate_xml_scalar(s, &xpath, mode),
            None => None,
        });
    }

    write_string_column(batch, col_idx, ct, out_vals)
}

pub fn apply_xml_explode(
    batch: &RecordBatch,
    ct: &CompiledTransform,
) -> Result<RecordBatch, PipelineError> {
    let (_, string_arr) = resolve_string_column(batch, &ct.column)?;
    let (path, mode) = extract_xml_args(ct)?;
    let xpath = compile_xpath(&path)?;

    let pre_actions = pre_actions_without_xml(ct);
    let ctx = BatchContext { batch };
    let mut exploded_vals: Vec<Option<String>> = Vec::new();
    let mut row_map: Vec<usize> = Vec::new();

    for row in 0..string_arr.len() {
        let mut val = cell_string(string_arr, row);
        for action in &pre_actions {
            val = apply_action(action, &val, row, &ctx);
        }

        match val {
            Some(ref s) => {
                let items = evaluate_xml_nodes(s, &xpath, mode);
                if items.is_empty() {
                    exploded_vals.push(None);
                    row_map.push(row);
                } else {
                    for item in items {
                        exploded_vals.push(Some(item));
                        row_map.push(row);
                    }
                }
            }
            None => {
                exploded_vals.push(None);
                row_map.push(row);
            }
        }
    }

    let out_col_name = ct.alias.as_deref().unwrap_or(&ct.column);
    expand_batch_by_row_map(batch, out_col_name, exploded_vals, &row_map)
}

fn extract_xml_args(ct: &CompiledTransform) -> Result<(String, XmlOutputMode), PipelineError> {
    ct.actions
        .iter()
        .find_map(|a| match a {
            CompiledAction::XmlExtract { path, mode } | CompiledAction::XmlExplode { path, mode } => {
                Some((path.clone(), *mode))
            }
            _ => None,
        })
        .ok_or_else(|| PipelineError::Config("xml 动作缺少 path".into()))
}

fn pre_actions_without_xml<'a>(ct: &'a CompiledTransform) -> Vec<&'a CompiledAction> {
    ct.actions
        .iter()
        .filter(|a| {
            !matches!(
                a,
                CompiledAction::XmlExtract { .. } | CompiledAction::XmlExplode { .. }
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

fn compile_xpath(path: &str) -> Result<sxd_xpath::XPath, PipelineError> {
    let factory = sxd_xpath::Factory::new();
    factory
        .build(path)
        .map_err(|e| PipelineError::Config(format!("无效 XPath '{path}': {e}")))?
        .ok_or_else(|| PipelineError::Config(format!("无效 XPath '{path}'")))
}

fn parse_document(s: &str) -> Result<sxd_document::Package, PipelineError> {
    parser::parse(s).map_err(|e| PipelineError::Config(format!("无效 XML: {e}")))
}

fn evaluate_xml_scalar(
    xml: &str,
    xpath: &sxd_xpath::XPath,
    mode: XmlOutputMode,
) -> Option<String> {
    let package = parse_document(xml).ok()?;
    let document = package.as_document();
    let context = Context::new();
    let value = xpath.evaluate(&context, document.root()).ok()?;
    value_to_string(value, mode)
}

fn evaluate_xml_nodes(xml: &str, xpath: &sxd_xpath::XPath, mode: XmlOutputMode) -> Vec<String> {
    let Ok(package) = parse_document(xml) else {
        return vec![];
    };
    let document = package.as_document();
    let context = Context::new();
    let Ok(value) = xpath.evaluate(&context, document.root()) else {
        return vec![];
    };
    nodes_to_strings(value, mode)
}

fn value_to_string(value: Value<'_>, mode: XmlOutputMode) -> Option<String> {
    match value {
        Value::Nodeset(nodes) => nodes
            .document_order_first()
            .map(|n| node_to_string(n, mode)),
        Value::String(s) => Some(s),
        Value::Number(n) => Some(n.to_string()),
        Value::Boolean(b) => Some(b.to_string()),
    }
}

fn nodes_to_strings(value: Value<'_>, mode: XmlOutputMode) -> Vec<String> {
    match value {
        Value::Nodeset(nodes) => {
            let mut out: Vec<String> = nodes
                .document_order()
                .into_iter()
                .map(|n| node_to_string(n, mode))
                .collect();
            if out.is_empty() {
                out = nodes.iter().map(|n| node_to_string(n, mode)).collect();
            }
            out
        }
        Value::String(s) => vec![s],
        Value::Number(n) => vec![n.to_string()],
        Value::Boolean(b) => vec![b.to_string()],
    }
}

fn node_to_string(node: sxd_xpath::nodeset::Node<'_>, mode: XmlOutputMode) -> String {
    match mode {
        XmlOutputMode::Text => node.string_value(),
        XmlOutputMode::Xml => element_outer_xml(node),
    }
}

fn element_outer_xml(node: sxd_xpath::nodeset::Node<'_>) -> String {
    match node {
        sxd_xpath::nodeset::Node::Element(el) => element_to_xml(el),
        other => other.string_value(),
    }
}

fn element_to_xml(el: Element<'_>) -> String {
    let mut out = format!("<{}", el.name().local_part());
    for attr in el.attributes() {
        out.push(' ');
        out.push_str(attr.name().local_part());
        out.push_str("=\"");
        out.push_str(&xml_escape(attr.value()));
        out.push('"');
    }
    out.push('>');
    for child in el.children() {
        match child {
            sxd_document::dom::ChildOfElement::Element(child_el) => {
                out.push_str(&element_to_xml(child_el));
            }
            sxd_document::dom::ChildOfElement::Text(t) => out.push_str(t.text()),
            _ => {}
        }
    }
    out.push_str("</");
    out.push_str(el.name().local_part());
    out.push('>');
    out
}

fn xml_escape(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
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

    const SAMPLE: &str = r#"<root><item id="1">A</item><item id="2">B</item></root>"#;

    #[test]
    fn extract_item_text() {
        let xpath = compile_xpath("/root/item[1]").unwrap();
        assert_eq!(
            evaluate_xml_scalar(SAMPLE, &xpath, XmlOutputMode::Text).as_deref(),
            Some("A")
        );
    }

    #[test]
    fn explode_items() {
        let xpath = compile_xpath("/root/item").unwrap();
        let items = evaluate_xml_nodes(SAMPLE, &xpath, XmlOutputMode::Text);
        assert_eq!(items, vec!["A".to_string(), "B".to_string()]);
    }
}
