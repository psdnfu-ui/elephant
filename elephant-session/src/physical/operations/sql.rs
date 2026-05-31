//! sql — 在 YAML 流水线中执行 Spark-SQL。

use std::sync::Arc;

use elephant_common::error::PipelineError;
use elephant_common::config::Step;

use crate::runtime::ExecutionContext;
use crate::session::ElephantSession;
use crate::physical::operations::common::{resolve_alias, store_shard_map_output};
use crate::physical::operations::Operation;
use crate::sql::SqlResult;

fn pipe_table_name(input: &str) -> String {
    format!("_pipe_{input}")
}

#[derive(Default)]
pub struct SqlOp;

impl Operation for SqlOp {
    fn name(&self) -> &'static str {
        "sql"
    }

    fn execute(&self, step: &Step, ctx: &mut dyn ExecutionContext) -> Result<(), PipelineError> {
        let session: Arc<ElephantSession> = ctx
            .session_arc()
            .ok_or_else(|| PipelineError::Config("sql 算子需要 ElephantSession".into()))?;

        let statement = step
            .statement
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| PipelineError::Config("sql: statement 缺失".into()))?;

        if let Some(input) = step.input.as_deref() {
            let fs = ctx
                .get_file_set(input)
                .ok_or_else(|| {
                    PipelineError::Config(format!("sql: input 别名 '{input}' 不存在"))
                })?
                .clone();
            let table = pipe_table_name(input);
            session.register_temp_file_set(&table, fs)?;
            ctx.logger().info(&format!(
                "  sql: 已将 pipeline 别名 '{input}' 注册为 TEMP TABLE {table}"
            ));
        }

        ctx.logger().info(&format!("  sql: {statement}"));
        let result = session.sql(statement)?;

        match result {
            SqlResult::DataFrame(df) => {
                let alias = resolve_alias(step, "sql_out");
                let (fs, _) = session.materialize_sql_plan(df.plan())?;
                store_shard_map_output(ctx, &alias, fs)?;
                let rows = ctx.last().ok().map(|d| d.row_count()).unwrap_or(0);
                ctx.logger().info(&format!("  sql: SELECT → alias '{alias}' ({rows} rows)"));
            }
            SqlResult::Ok(msg) => {
                ctx.logger().info(&format!("  sql: {msg}"));
            }
            SqlResult::Tables(tables) => {
                if tables.is_empty() {
                    ctx.logger().info("  sql: (empty tables)");
                } else {
                    for t in tables {
                        ctx.logger().info(&format!("  sql: table {t}"));
                    }
                }
            }
            SqlResult::Schema { name, columns } => {
                ctx.logger().info(&format!("  sql: Table {name}"));
                for (col, ty) in columns {
                    ctx.logger().info(&format!("    {col}: {ty}"));
                }
            }
            SqlResult::TableCreated {
                name,
                row_count,
                columns,
                source,
            } => {
                if let Some(src) = source {
                    ctx.logger().info(&format!(
                        "  sql: Table '{name}' created from {src} ({row_count} rows)"
                    ));
                } else {
                    ctx.logger().info(&format!(
                        "  sql: Table '{name}' created ({row_count} rows)"
                    ));
                }
                for (col, ty) in columns {
                    ctx.logger().info(&format!("    {col}: {ty}"));
                }
            }
            SqlResult::Exported {
                name,
                path,
                format,
                row_count,
            } => {
                ctx.logger().info(&format!(
                    "  sql: Exported '{name}': {row_count} row(s) → {path} ({format})"
                ));
            }
        }

        Ok(())
    }
}
