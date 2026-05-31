//! apply_regex_extract — 正则捕获组提取多列。

use std::sync::Arc;

use arrow::array::Array;
use arrow::array::{ArrayRef, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;

use elephant_common::error::PipelineError;

use super::actions::{apply_action, BatchContext};
use super::compile::{CompiledAction, CompiledTransform};
use super::expand::resolve_string_column;
use super::parallel::par_map_rows;

/// 从源列按正则捕获组提取多个新列，添加到 batch。
pub fn apply_regex_extract(
    batch: &RecordBatch,
    ct: &CompiledTransform,
) -> Result<RecordBatch, PipelineError> {
    let (_, string_arr) = resolve_string_column(batch, &ct.column)?;

    let pre_actions: Vec<&CompiledAction> = ct
        .actions
        .iter()
        .filter(|a| !matches!(a, CompiledAction::RegexExtract { .. }))
        .collect();
    let (pattern, groups) = ct
        .actions
        .iter()
        .find_map(|a| match a {
            CompiledAction::RegexExtract { pattern, groups } => Some((pattern, groups)),
            _ => None,
        })
        .ok_or_else(|| PipelineError::Config("regex_extract 动作未找到".into()))?;

    let ctx = BatchContext { batch };
    let num_rows = string_arr.len();
    let n_groups = groups.len();

    let row_groups: Vec<Vec<Option<String>>> = par_map_rows(num_rows, |row| {
        let mut val = if string_arr.is_null(row) {
            None
        } else {
            Some(string_arr.value(row).to_string())
        };

        for action in &pre_actions {
            val = apply_action(action, &val, row, &ctx);
        }

        match val {
            Some(ref s) => match pattern.captures(s) {
                Some(caps) => groups
                    .iter()
                    .map(|group| {
                        caps.get(group.index)
                            .or_else(|| caps.name(&group.name))
                            .map(|m| m.as_str().to_string())
                    })
                    .collect(),
                None => vec![None; n_groups],
            },
            None => vec![None; n_groups],
        }
    });

    let group_results: Vec<Vec<Option<String>>> = (0..n_groups)
        .map(|gi| row_groups.iter().map(|row| row[gi].clone()).collect())
        .collect();

    let schema = batch.schema();
    let mut new_fields: Vec<Field> = schema.fields().iter().map(|f| f.as_ref().clone()).collect();
    let mut new_cols: Vec<ArrayRef> = (0..schema.fields().len())
        .map(|i| batch.column(i).clone())
        .collect();

    for (gi, group) in groups.iter().enumerate() {
        let col_name = match ct.alias.as_deref() {
            Some(alias) if groups.len() == 1 => alias.to_string(),
            Some(alias) => format!("{alias}_{}", group.name),
            None => group.name.clone(),
        };
        let new_arr: StringArray = group_results[gi]
            .iter()
            .map(|opt| opt.as_deref())
            .collect();

        if let Some(existing_idx) = new_fields.iter().position(|f| f.name() == col_name.as_str())
        {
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

#[cfg(test)]
mod tests {
    use regex::Regex;

    use super::super::compile::derive_groups_from_pattern;

    #[test]
    fn derive_named_groups() {
        let re = Regex::new(r"(?<year>\d{4})-(?<month>\d{2})").unwrap();
        let groups = derive_groups_from_pattern(&re);
        assert_eq!(groups.len(), 2);
        assert_eq!(groups[0].name, "year");
        assert_eq!(groups[1].name, "month");
    }
}
