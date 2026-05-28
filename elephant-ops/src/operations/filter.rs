//! filter — 条件筛选 + shard 透传。

use arrow::array::BooleanArray;
use arrow::compute::filter_record_batch;
use elephant_common::error::PipelineError;
use elephant_common::FileSet;
use elephant_config::config::{ConditionRule, Step};
use elephant_context::{Context, Dataset};
use crate::operations::common::{get_batches, resolve_alias};
use crate::operations::Operation;

pub struct FilterOp;
impl Operation for FilterOp {
    fn name(&self) -> &'static str { "filter" }
    fn execute(&self, step: &Step, ctx: &mut Context) -> Result<(), PipelineError> {
        let alias = resolve_alias(step, "filtered");
        let conditions = step.conditions.as_ref().ok_or_else(|| PipelineError::Config("filter: conditions 缺失".into()))?;
        let input_name = step.input.as_deref().unwrap_or("");
        let conds: &[ConditionRule] = conditions;
        let result: Vec<_> = if let Some(fs) = ctx.get_file_set(input_name) {
            fs.par_process(move |batch| {
                let mask = build_mask(batch, conds)?;
                Ok(filter_record_batch(batch, &mask)?)
            })?
        } else {
            let input = ctx.resolve_input(step.input.as_deref())?;
            get_batches(input).iter().map(|b| {
                let mask = build_mask(b, conds)?;
                Ok(filter_record_batch(b, &mask)?)
            }).collect::<Result<Vec<arrow::record_batch::RecordBatch>, PipelineError>>()?
        };
        ctx.store(alias.clone(), Dataset::Batches(result.clone()));
        if !result.is_empty() && ctx.get_file_set(input_name).is_some() {
            let shard_size = ctx.runtime_config().shard_size_mb.map(|mb| mb*1024/64).unwrap_or(16000);
            let temp = ctx.step_temp_dir("filter");
            let fs = FileSet::write_shards(&result, shard_size, &temp, "filter")?;
            ctx.store_file_set(alias, fs);
        }
        Ok(())
    }
}
fn build_mask(b: &arrow::record_batch::RecordBatch, conds: &[ConditionRule]) -> Result<BooleanArray, PipelineError> {
    let n = b.num_rows();
    let mut mask = BooleanArray::from(vec![true; n]);
    for c in conds {
        let ci = b.schema().index_of(&c.column).map_err(|_| PipelineError::Config(format!("列 '{}' 不存在", c.column)))?;
        mask = arrow::compute::and(&mask, &eval_cond(b.column(ci), &c.op, &c.value, n)?)?;
    }
    Ok(mask)
}
fn eval_cond(col: &arrow::array::ArrayRef, op: &str, val: &serde_yaml::Value, n: usize) -> Result<BooleanArray, PipelineError> {
    let r: Vec<bool> = (0..n).map(|i| {
        if let Some(a) = col.as_any().downcast_ref::<arrow::array::Int64Array>() {
            let v = a.value(i); let tv = val.as_i64().unwrap_or(0);
            match op { "eq"=>v==tv,"neq"=>v!=tv,"gt"=>v>tv,"gte"=>v>=tv,"lt"=>v<tv,"lte"=>v<=tv, _=>true }
        } else if let Some(a) = col.as_any().downcast_ref::<arrow::array::Float64Array>() {
            let v = a.value(i); let tv = val.as_f64().unwrap_or(0.0);
            match op { "eq"=>(v-tv).abs()<1e-10,"neq"=>(v-tv).abs()>=1e-10,"gt"=>v>tv,"gte"=>v>=tv,"lt"=>v<tv,"lte"=>v<=tv, _=>true }
        } else if let Some(a) = col.as_any().downcast_ref::<arrow::array::StringArray>() {
            let v = a.value(i); let tv = val.as_str().unwrap_or("");
            match op { "eq"=>v==tv,"neq"=>v!=tv,"contains"=>v.contains(tv),"startswith"=>v.starts_with(tv),"endswith"=>v.ends_with(tv), _=>true }
        } else { true }
    }).collect();
    Ok(BooleanArray::from(r))
}
