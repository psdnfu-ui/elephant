//! write — merge FileSet → 输出文件（本地或远程 SFTP/FTP）。

mod remote;

use std::path::Path;
use std::sync::Arc;

use arrow::datatypes::Schema;
use arrow::record_batch::RecordBatch;
use elephant_common::error::PipelineError;
use elephant_config::config::{Step, TargetDef};
use elephant_context::{Dataset, ExecutionContext};

use crate::operations::common::{get_batches, resolve_alias};
use crate::operations::Operation;

use remote::upload_write_target;

#[derive(Default)]
pub struct WriteOp;

impl Operation for WriteOp {
    fn name(&self) -> &'static str {
        "write"
    }

    fn execute(&self, step: &Step, ctx: &mut dyn ExecutionContext) -> Result<(), PipelineError> {
        let alias = resolve_alias(step, "out");
        let input_name = step.input.as_deref().unwrap_or("");
        let batches = if let Some(fs) = ctx.get_file_set(input_name) {
            fs.read_all()?
        } else {
            let input = ctx.resolve_input(step.input.as_deref())?;
            get_batches(input).to_vec()
        };

        if let Some(ref target) = step.target {
            let temp_dir = ctx.step_temp_dir("write");
            write_target(ctx, target, &batches, &temp_dir)?;
        }

        ctx.store(alias.clone(), Dataset::empty());
        Ok(())
    }
}

fn write_target(
    ctx: &dyn ExecutionContext,
    target: &TargetDef,
    batches: &[RecordBatch],
    temp_dir: &Path,
) -> Result<(), PipelineError> {
    let schema = batches
        .first()
        .map(|b| b.schema())
        .unwrap_or_else(|| Arc::new(Schema::empty()));
    let writer_type = writer_type_for_path(&target.path);

    if target.remote.is_some() {
        let ext = Path::new(&target.path)
            .extension()
            .and_then(|e| e.to_str())
            .unwrap_or("csv");
        let temp_path = temp_dir.join(format!("upload.{ext}"));
        let mut local_target = target.clone();
        local_target.remote = None;
        local_target.path = temp_path.to_string_lossy().into_owned();

        if let Some(writer) = ctx.io_registry().get_writer(writer_type) {
            writer.write(&local_target, batches, schema.as_ref())?;
        } else {
            return Err(PipelineError::Config(format!(
                "未注册的 writer: {writer_type}"
            )));
        }
        upload_write_target(target, &temp_path)?;
        return Ok(());
    }

    if let Some(writer) = ctx.io_registry().get_writer(writer_type) {
        writer.write(target, batches, schema.as_ref())?;
    } else {
        return Err(PipelineError::Config(format!(
            "未注册的 writer: {writer_type}"
        )));
    }
    Ok(())
}

fn writer_type_for_path(path: &str) -> &'static str {
    if Path::new(path)
        .extension()
        .and_then(|e| e.to_str())
        .is_some_and(|e| e.eq_ignore_ascii_case("parquet"))
    {
        "parquet"
    } else {
        "csv"
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn writer_type_parquet_by_extension() {
        assert_eq!(writer_type_for_path("/out/data.parquet"), "parquet");
        assert_eq!(writer_type_for_path("/remote/out.csv"), "csv");
    }
}
