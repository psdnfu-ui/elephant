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
    let sql = normalize_create_table_as_select(trimmed);
    normalize_insert_into_table(&sql)
}

/// `CREATE TABLE t SELECT ...` → 插入 `AS`（sqlparser 要求）。
fn normalize_create_table_as_select(sql: &str) -> String {
    let upper = sql.to_ascii_uppercase();
    if !is_create_table_statement(&upper) {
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

fn is_create_table_statement(upper: &str) -> bool {
    upper.contains("CREATE TABLE") || upper.contains("CREATE TEMP TABLE")
}

/// `INSERT INTO t SELECT ...` → `INSERT INTO TABLE t SELECT ...`（sqlparser 要求 TABLE）。
fn normalize_insert_into_table(sql: &str) -> String {
    let upper = sql.to_ascii_uppercase();
    if !upper.contains("INSERT") || !upper.contains(" INTO ") {
        return sql.to_string();
    }
    if upper.contains(" INTO TABLE ") {
        return sql.to_string();
    }
    let Some(insert_pos) = upper.find("INSERT") else {
        return sql.to_string();
    };
    let Some(into_rel) = upper[insert_pos..].find(" INTO ") else {
        return sql.to_string();
    };
    let after_into = insert_pos + into_rel + " INTO ".len();
    let rest = upper.get(after_into..).unwrap_or("");
    if rest.starts_with("TABLE ") || rest.starts_with("TABLE\t") {
        return sql.to_string();
    }
    let mut out = String::with_capacity(sql.len() + 6);
    out.push_str(&sql[..after_into]);
    out.push_str("TABLE ");
    out.push_str(sql.get(after_into..).unwrap_or(""));
    out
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
    fn create_table_select_without_as_inserts_as() {
        let stmt =
            parse_one_statement("CREATE TABLE aa SELECT customer FROM orders").expect("parse");
        match stmt {
            Statement::CreateTable(create) => assert!(create.query.is_some()),
            other => panic!("expected CreateTable, got {other:?}"),
        }
    }

    #[test]
    fn create_temp_table_select_without_as_inserts_as() {
        let stmt =
            parse_one_statement("CREATE TEMP TABLE aa SELECT 1 AS n FROM orders").expect("parse");
        assert!(matches!(stmt, Statement::CreateTable { .. }));
    }

    #[test]
    fn insert_into_without_table_inserts_table_keyword() {
        let stmt = parse_one_statement("INSERT INTO aa SELECT customer FROM orders").expect("parse");
        assert!(matches!(stmt, Statement::Insert { .. }));
        let stmt2 =
            parse_one_statement("INSERT OVERWRITE INTO dst SELECT * FROM src").expect("parse");
        assert!(matches!(stmt2, Statement::Insert { .. }));
        let stmt3 =
            parse_one_statement("INSERT INTO TABLE base SELECT * FROM base").expect("parse");
        assert!(matches!(stmt3, Statement::Insert { .. }));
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
