//! transform — 列变换，支持多种动作。

mod apply;
mod actions;
mod compile;
mod expand;
mod explode;
mod json;
mod parallel;
mod pipeline;
mod regex_explode;
mod regex_extract;
mod regex_replace;
mod vector;
mod xml;

use std::sync::Arc;

use arrow::record_batch::RecordBatch;
use elephant_common::error::PipelineError;
use elephant_common::config::Step;
use crate::runtime::{Dataset, ExecutionContext};

use crate::physical::operations::common::{
    apply_output_column_list, get_batches, resolve_alias, resolve_shard_prefix, store_shard_map_output,
};
use crate::physical::operations::Operation;
use crate::physical::shard::{shard_map, MapConfig};

use compile::compile_transforms;
use pipeline::apply_transforms;

#[derive(Default)]
pub struct TransformOp;

impl Operation for TransformOp {
    fn name(&self) -> &'static str {
        "transform"
    }

    fn execute(&self, step: &Step, ctx: &mut dyn ExecutionContext) -> Result<(), PipelineError> {
        let alias = resolve_alias(step, "transformed");
        let transforms = step.transforms.as_deref().unwrap_or(&[]);

        if transforms.is_empty() {
            let input = ctx.resolve_input(step.input.as_deref())?;
            ctx.store(alias, Dataset::Batches(get_batches(input).to_vec()));
            return Ok(());
        }

        for def in transforms {
            let action_name = if def.action.is_empty() {
                def.actions
                    .as_ref()
                    .map(|acts| {
                        acts.iter()
                            .map(|a| a.action.as_str())
                            .collect::<Vec<_>>()
                            .join("→")
                    })
                    .unwrap_or_else(|| "?".into())
            } else {
                def.action.clone()
            };
            let out_cols = if action_name == "regex_extract" {
                let groups: Vec<String> = def
                    .args
                    .as_ref()
                    .and_then(|a| a.get("groups"))
                    .and_then(|g| g.as_sequence())
                    .map(|seq| {
                        seq.iter()
                            .filter_map(|v| {
                                v.get("name")
                                    .and_then(|n| n.as_str())
                                    .map(|s| s.to_string())
                            })
                            .collect()
                    })
                    .unwrap_or_default();
                match def.alias.as_deref() {
                    Some(prefix) if !groups.is_empty() => groups
                        .iter()
                        .map(|g| format!("{prefix}_{g}"))
                        .collect::<Vec<_>>()
                        .join(", "),
                    _ => groups.join(", "),
                }
            } else {
                def.alias.clone().unwrap_or_else(|| def.column.clone())
            };
            ctx.logger().info(&format!(
                "  🔧 '{}' → '{}' ({action_name})",
                def.column, out_cols
            ));
        }

        if let Some(ref out_cols) = step.output_columns
            && !out_cols.is_empty() {
                ctx.logger().info(&format!("  📤 output_columns: [{}]", out_cols.join(", ")));
            }

        let compiled = compile_transforms(transforms)?;
        let compiled = Arc::new(compiled);
        let output_columns = step.output_columns.clone();
        let input_columns = step.input_columns.clone();

        let input_name = step.input.as_deref().unwrap_or("");
        let prefix = resolve_shard_prefix(ctx, &format!("transform_{alias}"));

        let out_fs = shard_map(
            step,
            ctx,
            input_name,
            "transform",
            &prefix,
            MapConfig::transform(),
            {
                let compiled = Arc::clone(&compiled);
                move |batch| {
                    let batch = if let Some(ref cols) = input_columns {
                        apply_input_columns_for_list(&batch, cols)?
                    } else {
                        batch
                    };
                    let transformed = apply_transforms(&batch, compiled.as_ref())?;
                    apply_output_column_list(&transformed, &output_columns)
                }
            },
        )?;

        store_shard_map_output(ctx, &alias, out_fs)
    }
}

fn apply_input_columns_for_list(
    batch: &RecordBatch,
    cols: &[String],
) -> Result<RecordBatch, PipelineError> {
    let schema = batch.schema();
    let mut new_cols = Vec::new();
    let mut new_fields = Vec::new();
    for col_name in cols {
        let idx = schema
            .index_of(col_name)
            .map_err(|_| PipelineError::Config(format!("列 '{}' 不存在", col_name)))?;
        new_cols.push(batch.column(idx).clone());
        new_fields.push(schema.field(idx).clone());
    }
    let new_schema = Arc::new(arrow::datatypes::Schema::new(new_fields));
    Ok(RecordBatch::try_new(new_schema, new_cols)?)
}
