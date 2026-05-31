//! 组内 sub_pipeline 顺序调度。

use std::collections::HashMap;
use std::path::PathBuf;

use arrow::compute::concat_batches;
use arrow::record_batch::RecordBatch;
use elephant_common::error::PipelineError;
use elephant_common::config::Step;
use crate::runtime::{scoped::seed_group_input, ExecutionContext, GroupScope};

use crate::physical::operations;

const GROUP_INPUT_ALIAS: &str = "_group_input";

const BANNED_OPS: &[&str] = &["collect", "group_apply", "read"];

pub fn run_sub_pipeline(
    steps: &[Step],
    parent: &dyn ExecutionContext,
    group_batch: RecordBatch,
    group_keys: &HashMap<String, String>,
    temp_dir: PathBuf,
) -> Result<Option<RecordBatch>, PipelineError> {
    if steps.is_empty() {
        return Ok(None);
    }

    for step in steps {
        if BANNED_OPS.contains(&step.operation.as_str()) {
            return Err(PipelineError::Config(format!(
                "group_apply 子 pipeline 不允许算子 '{}'",
                step.operation
            )));
        }
        if step.operation == "read" {
            return Err(PipelineError::Config(
                "group_apply 子 pipeline 不允许 read".into(),
            ));
        }
    }

    let input_batch = group_batch.clone();
    let mut scope = GroupScope::new(parent, group_keys.clone(), temp_dir.clone());
    seed_group_input(&mut scope, GROUP_INPUT_ALIAS, group_batch, &temp_dir)?;

    let mut last_alias: Option<String> = None;
    let mut last_data: Option<RecordBatch> = None;

    for step in steps {
        let mut exec_step = step.clone();
        if exec_step.input.is_none() && last_alias.is_none() {
            exec_step.input = Some(GROUP_INPUT_ALIAS.to_string());
        } else if exec_step.input.is_none() {
            exec_step.input = last_alias.clone();
        }
        operations::execute_step(&exec_step, &mut scope)?;
        last_alias = scope.last_alias();
        if step.operation != "write"
            && let Some(alias) = &last_alias
        {
            last_data = read_alias_batch(&scope, alias)?;
        }
    }

    if last_data.is_none()
        && steps
            .last()
            .is_some_and(|s| s.operation == "write")
        && input_batch.num_rows() > 0
    {
        last_data = Some(input_batch);
    }

    Ok(last_data)
}

fn read_alias_batch(
    ctx: &dyn ExecutionContext,
    alias: &str,
) -> Result<Option<RecordBatch>, PipelineError> {
    if let Some(fs) = ctx.get_file_set(alias) {
        let batches = fs.read_all()?;
        if batches.is_empty() {
            return Ok(None);
        }
        if batches.len() == 1 {
            return Ok(Some(batches[0].clone()));
        }
        return Ok(Some(concat_batches(&batches[0].schema(), &batches)?));
    }
    let ds = ctx.get(alias)?;
    let batches: Vec<_> = ds.batches().to_vec();
    if batches.is_empty() {
        return Ok(None);
    }
    if batches.len() == 1 {
        return Ok(Some(batches[0].clone()));
    }
    Ok(Some(concat_batches(&batches[0].schema(), &batches)?))
}
