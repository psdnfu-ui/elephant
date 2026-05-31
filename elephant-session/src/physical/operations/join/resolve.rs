//! 解析 join 左右表输入。

use arrow::record_batch::RecordBatch;
use elephant_common::error::PipelineError;
use elephant_common::config::Step;
use crate::runtime::ExecutionContext;

pub fn load_side_batches(
    ctx: &dyn ExecutionContext,
    name: &str,
) -> Result<Vec<RecordBatch>, PipelineError> {
    if name.is_empty() {
        return Ok(vec![]);
    }
    if let Some(fs) = ctx.get_file_set(name) {
        return fs.read_all();
    }
    if let Ok(ds) = ctx.get(name) {
        return Ok(crate::physical::operations::common::get_batches(ds).to_vec());
    }
    Ok(vec![])
}

pub fn resolve_right_name(step: &Step) -> &str {
    if let Some(ref r) = step.right {
        match r {
            elephant_common::config::SourceOrRef::Ref { dataset } => dataset.as_str(),
            _ => "",
        }
    } else if let Some(ref inputs) = step.inputs {
        inputs.first().map(|s| s.as_str()).unwrap_or("")
    } else {
        ""
    }
}

pub fn can_co_located(
    ctx: &dyn ExecutionContext,
    left_name: &str,
    right_name: &str,
    join_cols: &[String],
) -> bool {
    let (Some(left_fs), Some(right_fs)) = (
        ctx.get_file_set(left_name),
        ctx.get_file_set(right_name),
    ) else {
        return false;
    };
    let (Some(left_sk), Some(right_sk)) = (&left_fs.shard_key, &right_fs.shard_key) else {
        return false;
    };
    !left_fs.is_empty()
        && left_fs.len() == right_fs.len()
        && left_sk.as_slice() == join_cols
        && right_sk.as_slice() == join_cols
}
