//! write — merge FileSet → 输出文件（本地或远程 SFTP/FTP）。

mod pipeline;
mod remote;

pub use pipeline::export_format_for_path;

use std::path::Path;

use arrow::record_batch::RecordBatch;
use elephant_common::error::PipelineError;
use elephant_common::config::Step;
use crate::runtime::{Dataset, ExecutionContext};

use crate::physical::operations::common::{get_batches, resolve_alias};
use crate::physical::operations::Operation;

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

        let Some(ref target) = step.target else {
            ctx.store(alias, Dataset::empty());
            return Ok(());
        };

        let temp_dir = ctx.resolve_work_dir("write");
        let files = resolve_input_files(ctx, input_name, &temp_dir)?;

        let lookup = if input_name.is_empty() {
            ctx.last_alias().unwrap_or_default()
        } else {
            input_name.to_string()
        };
        let merge_mode = ctx.write_merge_mode(&lookup);
        let group_meta = ctx
            .get_file_set(&lookup)
            .and_then(|fs| fs.group_meta.clone());

        let mut local_target = target.clone();
        let ext = Path::new(&target.path)
            .extension()
            .and_then(|e| e.to_str())
            .unwrap_or("csv");
        let local_path =         if target.remote.is_some() {
            temp_dir.join(format!("upload.{ext}"))
        } else {
            let resolved_path = ctx.resolve_path_template(&target.path);
            if let Some(parent) = Path::new(&resolved_path).parent() {
                std::fs::create_dir_all(parent)?;
            }
            std::path::PathBuf::from(resolved_path)
        };

        if target.remote.is_some() {
            local_target.remote = None;
            local_target.path = local_path.to_string_lossy().into_owned();
        } else {
            local_target.path = local_path.to_string_lossy().into_owned();
        }

        pipeline::write_streaming(
            step,
            ctx,
            &files,
            &local_target,
            &local_path,
            &temp_dir,
            merge_mode,
            group_meta.as_ref(),
        )?;

        if target.remote.is_some() {
            upload_write_target(target, &local_path)?;
        }

        ctx.store(alias, Dataset::empty());
        Ok(())
    }
}

fn resolve_input_files(
    ctx: &mut dyn ExecutionContext,
    input_name: &str,
    temp_dir: &Path,
) -> Result<Vec<std::path::PathBuf>, PipelineError> {
    if let Some(fs) = ctx.get_file_set(input_name) {
        return Ok(fs.files().to_vec());
    }
    let batches: Vec<RecordBatch> = {
        let input = ctx.resolve_input(Some(input_name))?;
        get_batches(input).to_vec()
    };
    if batches.is_empty() {
        return Ok(vec![]);
    }
    let in_dir = temp_dir.join("_input");
    std::fs::create_dir_all(&in_dir)?;
    let path = in_dir.join("in_0000.parquet");
    let schema = batches[0].schema();
    elephant_common::write_parquet_batches(&path, &schema, &batches)?;
    Ok(vec![path])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn writer_type_parquet_by_extension() {
        assert_eq!(
            pipeline::writer_type_for_path("/out/data.parquet"),
            "parquet"
        );
        assert_eq!(pipeline::writer_type_for_path("/remote/out.csv"), "csv");
    }
}
