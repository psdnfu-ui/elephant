//! read — 读取 CSV/Parquet → 内部 shard 输出（默认 16MB）。

use std::fs;
use std::io::{BufRead, BufReader};
use std::sync::Arc;
use arrow::csv::ReaderBuilder;
use arrow::datatypes::{DataType, Field};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use elephant_common::error::PipelineError;
use elephant_common::FileSet;
use elephant_config::config::Step;
use elephant_context::{Context, Dataset};
use crate::operations::common::resolve_alias;
use crate::operations::Operation;

pub struct ReadOp;
impl Operation for ReadOp {
    fn name(&self) -> &'static str { "read" }
    fn execute(&self, step: &Step, ctx: &mut Context) -> Result<(), PipelineError> {
        let alias = resolve_alias(step, "src");
        let batches = read_csv_or_parquet(step, ctx)?;

        let shard_size = ctx.runtime_config().shard_size_mb
            .map(|mb| mb * 1024 / 64).unwrap_or(16000);
        let temp_dir = ctx.step_temp_dir("read");
        let fs = FileSet::write_shards(&batches, shard_size, &temp_dir, "read")?;

        ctx.store(alias.clone(), Dataset::Batches(batches));
        ctx.store_file_set(alias, fs);
        Ok(())
    }
}

fn read_csv_or_parquet(step: &Step, ctx: &mut Context) -> Result<Vec<arrow::record_batch::RecordBatch>, PipelineError> {
    if let Some(ref source) = step.source {
        let path = &source.path;
        if path.ends_with(".parquet") {
            let file = fs::File::open(path)?;
            let reader = ParquetRecordBatchReaderBuilder::try_new(file)?.build()?;
            return Ok(reader.collect::<Result<Vec<_>, _>>()?);
        }
        let has_header = source.has_header;
        let delim = if source.separator.is_empty() { b',' } else { source.separator.as_bytes()[0] };
        let first_file = fs::File::open(path)?;
        let mut buf = BufReader::new(first_file);
        let mut header_line = String::new();
        if has_header { let _ = buf.read_line(&mut header_line); }
        let col_names: Vec<&str> = header_line.trim().split(delim as char).filter(|s| !s.is_empty()).collect();
        let schema = if col_names.is_empty() {
            let names: Vec<&str> = source.column_names.as_ref().map_or(
                vec!["col_0","col_1","col_2","col_3","col_4","col_5"],
                |cn| cn.iter().map(|s| s.as_str()).collect()
            );
            let fields: Vec<Field> = names.iter().map(|&n| Field::new(n, DataType::Utf8, true)).collect();
            Arc::new(arrow::datatypes::Schema::new(fields))
        } else {
            let fields: Vec<Field> = col_names.iter().map(|&n| Field::new(n, DataType::Utf8, true)).collect();
            Arc::new(arrow::datatypes::Schema::new(fields))
        };
        let file = fs::File::open(path)?;
        let reader = ReaderBuilder::new(schema).with_header(has_header).with_delimiter(delim).build(file)?;
        let mut batches = Vec::new();
        for batch in reader { batches.push(batch?); }
        Ok(batches)
    } else if let Some(ref dn) = step.dataset {
        let def = ctx.get_dataset_def(dn)?;
        let first_file = fs::File::open(&def.path)?;
        let mut buf = BufReader::new(first_file);
        let mut header_line = String::new();
        if def.has_header { let _ = buf.read_line(&mut header_line); }
        let col_names: Vec<&str> = header_line.trim().split(',').filter(|s| !s.is_empty()).collect();
        let schema = if col_names.is_empty() {
            let names: Vec<&str> = def.column_names.as_ref().map_or(
                vec!["col_0","col_1","col_2"],
                |cn| cn.iter().map(|s| s.as_str()).collect()
            );
            let fields: Vec<Field> = names.iter().map(|&n| Field::new(n, DataType::Utf8, true)).collect();
            Arc::new(arrow::datatypes::Schema::new(fields))
        } else {
            let fields: Vec<Field> = col_names.iter().map(|&n| Field::new(n, DataType::Utf8, true)).collect();
            Arc::new(arrow::datatypes::Schema::new(fields))
        };
        let file = fs::File::open(&def.path)?;
        let reader = ReaderBuilder::new(schema).with_header(def.has_header).build(file)?;
        let mut batches = Vec::new();
        for batch in reader { batches.push(batch?); }
        Ok(batches)
    } else {
        Ok(vec![])
    }
}
