//! TABLESAMPLE 子句预处理（sqlparser 0.53 不识别该语法）。

use elephant_common::error::PipelineError;

/// `FROM t TABLESAMPLE (N ROWS | P PERCENT)` 规格。
#[derive(Debug, Clone, PartialEq)]
pub struct TableSampleSpec {
    pub n: Option<usize>,
    pub fraction: Option<f64>,
}

/// 剥离 SQL 中的 `TABLESAMPLE (...)`，供 sqlparser 解析。
pub fn strip_tablesample(sql: &str) -> Result<(String, Option<TableSampleSpec>), PipelineError> {
    let re = regex::Regex::new(
        r"(?i)TABLESAMPLE\s*\(\s*(\d+(?:\.\d+)?)\s+(ROWS|PERCENT)\s*\)",
    )
    .map_err(|e| PipelineError::Config(format!("TABLESAMPLE regex: {e}")))?;

    let Some(caps) = re.captures(sql) else {
        return Ok((sql.to_string(), None));
    };

    let value: f64 = caps[1]
        .parse()
        .map_err(|_| PipelineError::Config("TABLESAMPLE: invalid numeric value".into()))?;
    let unit = caps[2].to_ascii_uppercase();
    let spec = if unit == "ROWS" {
        if value.fract() != 0.0 {
            return Err(PipelineError::Config(
                "TABLESAMPLE ROWS requires an integer row count".into(),
            ));
        }
        TableSampleSpec {
            n: Some(value as usize),
            fraction: None,
        }
    } else {
        TableSampleSpec {
            n: None,
            fraction: Some(value / 100.0),
        }
    };

    let clean = re.replace(sql, "").to_string();
    Ok((clean, Some(spec)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn strip_rows() {
        let (sql, spec) =
            strip_tablesample("SELECT * FROM orders TABLESAMPLE (5 ROWS) WHERE id = 1").unwrap();
        assert!(!sql.to_ascii_uppercase().contains("TABLESAMPLE"));
        assert_eq!(
            spec,
            Some(TableSampleSpec {
                n: Some(5),
                fraction: None,
            })
        );
    }

    #[test]
    fn strip_percent() {
        let (_, spec) =
            strip_tablesample("SELECT * FROM orders TABLESAMPLE (10 PERCENT)").unwrap();
        assert_eq!(
            spec,
            Some(TableSampleSpec {
                n: None,
                fraction: Some(0.1),
            })
        );
    }

    #[test]
    fn no_tablesample_unchanged() {
        let (sql, spec) = strip_tablesample("SELECT * FROM orders LIMIT 3").unwrap();
        assert_eq!(sql, "SELECT * FROM orders LIMIT 3");
        assert!(spec.is_none());
    }
}
