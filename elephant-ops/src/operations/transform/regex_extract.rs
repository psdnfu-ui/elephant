//! apply_regex_extract — 正则捕获组提取多列。

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;

use elephant_common::error::PipelineError;

use super::compile::{CompiledAction, CompiledTransform};

/// 从源列按正则捕获组提取多个新列，添加到 batch。
pub fn apply_regex_extract(
    batch: &RecordBatch,
    ct: &CompiledTransform,
) -> Result<RecordBatch, PipelineError> {
    let schema = batch.schema();
    let col_idx = schema.index_of(&ct.column)
        .map_err(|_| {
            let available: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
            PipelineError::Config(format!(
                "列 '{}' 不存在，可用列: [{}]",
                ct.column, available.join(", ")
            ))
        })?;

    let arr = batch.column(col_idx);
    let string_arr = arr.as_any().downcast_ref::<StringArray>()
        .ok_or_else(|| PipelineError::Config(format!("列 '{}' 不是字符串类型", ct.column)))?;

    let (pattern, groups) = ct.actions.iter()
        .find_map(|a| match a {
            CompiledAction::RegexExtract { pattern, groups } => Some((pattern, groups)),
            _ => None,
        })
        .ok_or_else(|| PipelineError::Config("regex_extract 动作未找到".into()))?;

    let num_rows = string_arr.len();
    let mut group_results: Vec<Vec<Option<String>>> = vec![Vec::with_capacity(num_rows); groups.len()];

    for row in 0..num_rows {
        if string_arr.is_null(row) {
            for g_res in group_results.iter_mut() { g_res.push(None); }
            continue;
        }
        let val = string_arr.value(row);
        match pattern.captures(val) {
            Some(caps) => {
                for (gi, group) in groups.iter().enumerate() {
                    group_results[gi].push(caps.get(group.index).map(|m| m.as_str().to_string()));
                }
            }
            None => {
                for g_res in group_results.iter_mut() { g_res.push(None); }
            }
        }
    }

    let mut new_fields: Vec<Field> = schema.fields().iter().map(|f| f.as_ref().clone()).collect();
    let mut new_cols: Vec<ArrayRef> = (0..schema.fields().len())
        .map(|i| batch.column(i).clone())
        .collect();

    for (gi, group) in groups.iter().enumerate() {
        let col_name = match ct.alias.as_deref() {
            Some(alias) => format!("{alias}_{}", group.name),
            None => group.name.clone(),
        };
        let new_arr: StringArray = group_results[gi].iter()
            .map(|opt| opt.as_deref())
            .collect();

        if let Some(existing_idx) = new_fields.iter().position(|f| f.name() == col_name.as_str()) {
            new_fields[existing_idx] = Field::new(&col_name, DataType::Utf8, true);
            new_cols[existing_idx] = Arc::new(new_arr);
        } else {
            new_fields.push(Field::new(&col_name, DataType::Utf8, true));
            new_cols.push(Arc::new(new_arr));
        }
    }

    let new_schema = Arc::new(Schema::new(new_fields));
    Ok(RecordBatch::try_new(new_schema, new_cols)?)
}
