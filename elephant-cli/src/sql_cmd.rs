//! `elephant sql` — 命令行执行单条 Spark-SQL。

use std::io::{self, IsTerminal, Read};
use std::process;

use arrow::record_batch::RecordBatch;
use elephant_common::format_table;
use elephant_session::{ElephantSession, SqlResult};

use crate::cli::SqlArgs;

const DEFAULT_PREVIEW_ROWS: usize = 8;
const MAX_CELL_LEN: usize = 120;

pub fn run(args: SqlArgs) {
    if args.tui {
        if args.sql.is_some() || args.file.is_some() {
            eprintln!("✗ --tui 不能与 SQL 参数或 -f 同时使用");
            process::exit(2);
        }
        return crate::tui::run(args.workspace);
    }

    let statement = match resolve_sql(&args) {
        Ok(s) => s,
        Err(e) => {
            eprintln!("✗ {e}");
            process::exit(2);
        }
    };

    let session = match ElephantSession::builder()
        .app_name("elephant")
        .workspace(&args.workspace)
        .build()
    {
        Ok(s) => s,
        Err(e) => {
            eprintln!("✗ {e}");
            process::exit(1);
        }
    };

    match session.sql(&statement) {
        Ok(result) => {
            print!("{}", format_sql_result(result));
        }
        Err(e) => {
            eprintln!("ERROR: {e}");
            process::exit(1);
        }
    }
}

fn resolve_sql(args: &SqlArgs) -> Result<String, String> {
    if let Some(sql) = &args.sql {
        let trimmed = sql.trim();
        if !trimmed.is_empty() {
            return Ok(trimmed.to_string());
        }
    }

    if let Some(path) = &args.file {
        return std::fs::read_to_string(path).map_err(|e| format!("无法读取 {path:?}: {e}"));
    }

    let stdin = io::stdin();
    if stdin.is_terminal() {
        return Err("需要提供 SQL 参数、-f 文件，或通过管道传入 stdin".into());
    }

    let mut buf = String::new();
    stdin
        .lock()
        .read_to_string(&mut buf)
        .map_err(|e| format!("读取 stdin 失败: {e}"))?;
    let trimmed = buf.trim();
    if trimmed.is_empty() {
        return Err("stdin 为空".into());
    }
    Ok(trimmed.to_string())
}

pub fn format_sql_result(result: SqlResult) -> String {
    let mut out = String::new();
    match result {
        SqlResult::Ok(msg) => {
            out.push_str(&msg);
            out.push('\n');
        }
        SqlResult::Tables(tables) => {
            if tables.is_empty() {
                out.push_str("(empty)\n");
            } else {
                for t in tables {
                    out.push_str(&format!("  {t}\n"));
                }
            }
        }
        SqlResult::Schema { name, columns } => {
            out.push_str(&format!("Table: {name}\n"));
            for (col, ty) in columns {
                out.push_str(&format!("  {col}: {ty}\n"));
            }
        }
        SqlResult::TableCreated {
            name,
            row_count,
            columns,
            source,
        } => {
            if let Some(src) = source {
                out.push_str(&format!(
                    "Table '{name}' created from {src} ({row_count} rows)\n"
                ));
            } else {
                out.push_str(&format!("Table '{name}' created ({row_count} rows)\n"));
            }
            for (col, ty) in columns {
                out.push_str(&format!("  {col}: {ty}\n"));
            }
        }
        SqlResult::Exported {
            name,
            path,
            format,
            row_count,
        } => {
            out.push_str(&format!(
                "Exported table '{name}': {row_count} row(s) → {path} ({format})\n"
            ));
        }
        SqlResult::DataFrame(df) => match df.collect_preview() {
            Ok(preview) => {
                let display_max = preview.row_limit.unwrap_or(DEFAULT_PREVIEW_ROWS);
                let batches = match preview.preview_batches {
                    Some(b) => b,
                    None => read_batches_from_parquet(&preview.file_set, display_max),
                };
                let row_count = count_batch_rows(&batches).min(display_max);
                let shards = preview.file_set.len();
                let meta = if let Some(limit) = preview.row_limit {
                    format!("{row_count} row(s) (LIMIT {limit}), {shards} shard(s):")
                } else {
                    format!("showing up to {row_count} row(s), {shards} shard(s):")
                };
                let table = format_table(&batches, display_max, MAX_CELL_LEN);
                out.push_str(&format!("{meta}\n\n{table}\n"));
            }
            Err(e) => {
                out.push_str(&format!("ERROR materializing: {e}\n"));
            }
        },
    }
    out
}

fn count_batch_rows(batches: &[RecordBatch]) -> usize {
    batches.iter().map(|b| b.num_rows()).sum()
}

fn read_batches_from_parquet(
    fs: &elephant_session::FileSet,
    max_rows: usize,
) -> Vec<RecordBatch> {
    let mut out = Vec::new();
    let mut remaining = max_rows;
    for path in fs.files() {
        if remaining == 0 {
            break;
        }
        let Ok(file) = std::fs::File::open(path) else {
            continue;
        };
        let Ok(builder) =
            parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(file)
        else {
            continue;
        };
        let Ok(mut reader) = builder.build() else {
            continue;
        };
        while remaining > 0 {
            let Some(Ok(batch)) = reader.next() else {
                break;
            };
            if batch.num_rows() <= remaining {
                remaining -= batch.num_rows();
                out.push(batch);
            } else {
                out.push(batch.slice(0, remaining));
                break;
            }
        }
    }
    out
}
