//! filter — 条件筛选（shard par_iter）。

use arrow::array::BooleanArray;
use arrow::compute::filter_record_batch;

use elephant_common::error::PipelineError;
use elephant_config::config::{ConditionRule, Step};
use elephant_context::{Context, Dataset};

use crate::operations::common::{get_batches, resolve_alias};
use crate::operations::Operation;

pub struct FilterOp;

impl Operation for FilterOp {
    fn name(&self) -> &'static str { "filter" }

    fn execute(&self, step: &Step, ctx: &mut Context) -> Result<(), PipelineError> {
        let alias = resolve_alias(step, "filtered");
        let conditions = step.conditions.as_ref()
            .ok_or_else(|| PipelineError::Config("filter: conditions 缺失".into()))?;

        let result = if let Some(ref fs) = ctx.files() {
            // shard par_iter: 并行处理每个分片
            let conds: &[ConditionRule] = conditions;
            let f = move |batch: &arrow::record_batch::RecordBatch| {
                let mask = build_mask(batch, conds)?;
                Ok(filter_record_batch(batch, &mask)?)
            };
            fs.par_process(f)?
        } else {
            let input = ctx.resolve_input(step.input.as_deref())?;
            get_batches(input).iter().map(|batch| {
                let mask = build_mask(batch, conditions)?;
                Ok(filter_record_batch(batch, &mask)?)
            }).collect::<Result<Vec<_>, _>>()?
        };

        ctx.store(alias, Dataset::Batches(result));
        Ok(())
    }
}

fn build_mask(batch: &arrow::record_batch::RecordBatch, conditions: &[ConditionRule]) -> Result<BooleanArray, PipelineError> {
    let n = batch.num_rows();
    let mut mask = BooleanArray::from(vec![true; n]);
    for cond in conditions {
        let col_idx = batch.schema().index_of(&cond.column)
            .map_err(|_| PipelineError::Config(format!("列 '{}' 不存在", cond.column)))?;
        let cond_mask = eval_condition(batch.column(col_idx), &cond.op, &cond.value, n)?;
        mask = arrow::compute::and(&mask, &cond_mask)?;
    }
    Ok(mask)
}

fn eval_condition(col: &arrow::array::ArrayRef, op: &str, val: &serde_yaml::Value, n: usize) -> Result<BooleanArray, PipelineError> {
    let is_int = col.as_any().downcast_ref::<arrow::array::Int64Array>().is_some();
    let is_float = col.as_any().downcast_ref::<arrow::array::Float64Array>().is_some();
    let is_str = col.as_any().downcast_ref::<arrow::array::StringArray>().is_some();
    let results: Vec<bool> = (0..n).map(|i| {
        if is_int {
            let v = col.as_any().downcast_ref::<arrow::array::Int64Array>().unwrap().value(i);
            let tv: i64 = val.as_i64().unwrap_or(0);
            match op { "eq" => v == tv, "neq" => v != tv, "gt" => v > tv, "gte" => v >= tv, "lt" => v < tv, "lte" => v <= tv, _ => true }
        } else if is_float {
            let v = col.as_any().downcast_ref::<arrow::array::Float64Array>().unwrap().value(i);
            let tv: f64 = val.as_f64().unwrap_or(0.0);
            match op { "eq" => (v - tv).abs() < 1e-10, "neq" => (v - tv).abs() >= 1e-10, "gt" => v > tv, "gte" => v >= tv, "lt" => v < tv, "lte" => v <= tv, _ => true }
        } else if is_str {
            let v = col.as_any().downcast_ref::<arrow::array::StringArray>().unwrap().value(i);
            let tv = val.as_str().unwrap_or("");
            match op { "eq" => v == tv, "neq" => v != tv, "contains" => v.contains(tv), "startswith" => v.starts_with(tv), "endswith" => v.ends_with(tv), _ => true }
        } else { true }
    }).collect();
    Ok(BooleanArray::from(results))
}
