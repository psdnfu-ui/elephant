//! dedup — 去重。

use std::collections::HashSet;

use arrow::record_batch::RecordBatch;
use elephant_common::error::PipelineError;
use elephant_config::config::Step;
use elephant_context::ExecutionContext;

use crate::operations::common::{resolve_alias, store_shard_map_output};
use crate::operations::Operation;
use crate::shard::{shard_map, MapConfig};

#[derive(Default)]
pub struct DedupOp;

impl Operation for DedupOp {
    fn name(&self) -> &'static str {
        "dedup"
    }

    fn execute(&self, step: &Step, ctx: &mut dyn ExecutionContext) -> Result<(), PipelineError> {
        let alias = resolve_alias(step, "deduped");
        let subset = step.subset.clone();
        let input_name = step.input.as_deref().unwrap_or("");
        let prefix = format!("dedup_{alias}");
        let out_fs = shard_map(
            step,
            ctx,
            input_name,
            "dedup",
            &prefix,
            MapConfig::preserve_layout(),
            move |batch| dedup_one(&batch, &subset),
        )?;
        store_shard_map_output(ctx, &alias, out_fs)
    }
}

fn dedup_one(b: &RecordBatch, subset: &Option<Vec<String>>) -> Result<RecordBatch, PipelineError> {
    let mut seen: HashSet<Vec<u8>> = HashSet::new();
    let mut keep = Vec::new();
    for row in 0..b.num_rows() {
        let key: Vec<u8> = if let Some(cols) = subset {
            cols.iter()
                .flat_map(|c| {
                    if let Ok(idx) = b.schema().index_of(c) {
                        let mut k = c.as_bytes().to_vec();
                        k.push(b':');
                        k.extend(format!("{:?}", b.column(idx)).as_bytes());
                        k
                    } else {
                        Vec::new()
                    }
                })
                .collect()
        } else {
            format!("row_{row}").as_bytes().to_vec()
        };
        if seen.insert(key) {
            keep.push(row as u64);
        }
    }
    let idx = arrow::array::UInt64Array::from(keep);
    let mut nc = Vec::new();
    for i in 0..b.num_columns() {
        nc.push(
            arrow::compute::take(b.column(i).as_ref(), &idx, None).map_err(PipelineError::Arrow)?,
        );
    }
    Ok(RecordBatch::try_new(b.schema(), nc)?)
}
