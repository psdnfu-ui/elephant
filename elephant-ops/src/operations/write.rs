//! write — merge 所有 shard → 输出最终文件。

use std::fs;
use std::sync::Arc;

use arrow::csv::WriterBuilder;
use parquet::arrow::ArrowWriter;

use elephant_common::error::PipelineError;
use elephant_config::config::Step;
use elephant_context::{Context, Dataset};

use crate::operations::common::resolve_alias;
use crate::operations::Operation;

pub struct WriteOp;

impl Operation for WriteOp {
    fn name(&self) -> &'static str { "write" }

    fn execute(&self, step: &Step, ctx: &mut Context) -> Result<(), PipelineError> {
        let alias = resolve_alias(step, "out");

        // merge: 优先从 FileSet 读取分片
        let batches = if let Some(ref fs) = ctx.files() {
            fs.read_all()?
        } else {
            let input = ctx.resolve_input(step.input.as_deref())?;
            input.batches().to_vec()
        };

        if let Some(ref target) = step.target {
            let path = &target.path;
            if let Some(parent) = std::path::Path::new(path).parent() {
                fs::create_dir_all(parent)?;
            }

            if path.ends_with(".parquet") {
                let file = fs::File::create(path)?;
                let schema = batches.first().map(|b| b.schema()).unwrap_or_else(|| Arc::new(arrow::datatypes::Schema::empty()));
                let mut writer = ArrowWriter::try_new(file, schema, None)?;
                for batch in &batches { writer.write(batch)?; }
                writer.close()?;
            } else {
                let file = fs::File::create(path)?;
                let mut writer = WriterBuilder::new().build(file);
                for batch in &batches { writer.write(batch)?; }
            }
        }

        ctx.store(alias, Dataset::empty());
        Ok(())
    }
}
