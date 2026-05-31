//! SQL 解析（sqlparser）。

use elephant_common::error::PipelineError;
use sqlparser::dialect::GenericDialect;
use sqlparser::parser::Parser;
use sqlparser::ast::Statement;

/// Spark 子集语法归一化（GenericDialect 不识别 `DESCRIBE TABLE t`）。
fn normalize_spark_sql(sql: &str) -> String {
    let trimmed = sql.trim();
    let upper = trimmed.to_ascii_uppercase();
    for prefix in ["DESCRIBE TABLE ", "DESC TABLE ", "DESCRIBE EXTENDED ", "DESC EXTENDED "] {
        if upper.starts_with(prefix) {
            let rest = &trimmed[prefix.len()..];
            let kw = if prefix.starts_with("DESC") { "DESC" } else { "DESCRIBE" };
            return format!("{kw} {rest}");
        }
    }
    normalize_create_table_options_select(trimmed)
}

/// `CREATE TABLE t OPTIONS(...) SELECT ...` → 插入 `AS`（sqlparser 要求）。
fn normalize_create_table_options_select(sql: &str) -> String {
    let upper = sql.to_ascii_uppercase();
    if !upper.contains("CREATE TABLE") || !upper.contains("OPTIONS") {
        return sql.to_string();
    }
    if upper.contains(" AS SELECT") {
        return sql.to_string();
    }
    if let Some(idx) = upper.rfind(" SELECT") {
        let mut out = String::with_capacity(sql.len() + 3);
        out.push_str(&sql[..idx]);
        out.push_str(" AS");
        out.push_str(&sql[idx..]);
        return out;
    }
    sql.to_string()
}

pub fn parse_one_statement(sql: &str) -> Result<Statement, PipelineError> {
    let dialect = GenericDialect {};
    let sql = normalize_spark_sql(sql);
    let mut stmts = Parser::parse_sql(&dialect, &sql)
        .map_err(|e| PipelineError::Config(format!("SQL parse error: {e}")))?;
    if stmts.len() != 1 {
        return Err(PipelineError::Config(format!(
            "expected exactly one SQL statement, got {}",
            stmts.len()
        )));
    }
    Ok(stmts.remove(0))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn describe_table_normalizes() {
        let stmt = parse_one_statement("DESCRIBE TABLE orders").expect("parse");
        assert!(matches!(stmt, Statement::ExplainTable { .. }));
        let stmt2 = parse_one_statement("DESCRIBE orders").expect("parse");
        assert!(matches!(stmt2, Statement::ExplainTable { .. }));
    }

    #[test]
    fn create_table_options_select_inserts_as() {
        let stmt = parse_one_statement(
            "CREATE TABLE out OPTIONS(path='/tmp/out.csv') SELECT * FROM orders",
        )
        .expect("parse");
        assert!(matches!(stmt, Statement::CreateTable { .. }));
    }

    #[test]
    fn drop_table_parses() {
        use sqlparser::ast::{ObjectType, Statement};
        let stmt = parse_one_statement("DROP TABLE orders").expect("parse");
        match stmt {
            Statement::Drop {
                object_type,
                if_exists,
                names,
                ..
            } => {
                assert_eq!(object_type, ObjectType::Table);
                assert!(!if_exists);
                assert_eq!(names.len(), 1);
            }
            other => panic!("expected Drop, got {other:?}"),
        }
        let stmt2 = parse_one_statement("DROP TABLE IF EXISTS missing").expect("parse");
        match stmt2 {
            Statement::Drop { if_exists, .. } => assert!(if_exists),
            other => panic!("expected Drop, got {other:?}"),
        }
    }
}
