//! read — 读取 CSV/Parquet → 输出 FileSet shard。

use std::fs;
use std::io::{BufRead, BufReader};
use std::sync::Arc;

use arrow::csv::ReaderBuilder;
use arrow::datatypes::{DataType, Field, Schema};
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

        if let Some(ref source) = step.source {
            let path = &source.path;
            if path.ends_with(".parquet") {
                let file = fs::File::open(path)?;
                let reader = ParquetRecordBatchReaderBuilder::try_new(file)?.build()?;
                let batches: Result<Vec<_>, _> = reader.collect();
                ctx.store(alias.clone(), Dataset::Batches(batches?));
            } else {
                let has_header = source.has_header;
                let delim = if source.separator.is_empty() { b',' } else { source.separator.as_bytes()[0] };

                let file = fs::File::open(path)?;
                let mut buf = BufReader::new(file);
                let mut header_line = String::new();
                if has_header { buf.read_line(&mut header_line)?; }
                let col_names: Vec<&str> = header_line.trim().split(delim as char).collect();
                let fields: Vec<Field> = col_names.iter().map(|&n| Field::new(n, DataType::Utf8, true)).collect();
                let schema = if fields.is_empty() { Schema::empty() } else { Schema::new(fields) };

                let file = fs::File::open(path)?;
                let reader = ReaderBuilder::new(Arc::new(schema)).with_header(has_header).with_delimiter(delim).build(file)?;
                let mut batches = Vec::new();
                for batch in reader { batches.push(batch?); }
                ctx.store(alias.clone(), Dataset::Batches(batches));
            }

            // 输出 shard FileSet
            let ds = ctx.last()?;
            let shard_size = ctx.runtime_config().shard_size_mb.map(|mb| mb * 1024 * 1024 / 64).unwrap_or(100_000);
            let temp_dir = ctx.step_temp_dir("read");
            let fs = FileSet::write_shards(ds.batches(), shard_size, &temp_dir, "read")?;
            ctx.store_file_set(alias, fs);
        } else if let Some(ref dataset_name) = step.dataset {
            let def = ctx.get_dataset_def(dataset_name)?;
            let file = fs::File::open(&def.path)?;
            let mut buf = BufReader::new(file);
            let mut header_line = String::new();
            if def.has_header { buf.read_line(&mut header_line)?; }
            let col_names: Vec<&str> = header_line.trim().split(',').collect();
            let fields: Vec<Field> = col_names.iter().map(|&n| Field::new(n, DataType::Utf8, true)).collect();
            let schema = Schema::new(fields);

            let file = fs::File::open(&def.path)?;
            let reader = ReaderBuilder::new(Arc::new(schema)).with_header(def.has_header).build(file)?;
            let mut batches = Vec::new();
            for batch in reader { batches.push(batch?); }
            ctx.store(alias.clone(), Dataset::Batches(batches));
        }

        Ok(())
    }
}
