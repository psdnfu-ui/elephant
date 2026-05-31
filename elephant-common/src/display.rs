//! Arrow 单元格与 CLI 表格格式化。

use arrow::array::*;
use arrow::record_batch::RecordBatch;

fn truncate_cell(s: &str, max_len: usize) -> String {
    if max_len == 0 {
        return String::new();
    }
    if s.len() <= max_len {
        return s.to_string();
    }
    if max_len <= 3 {
        return ".".repeat(max_len);
    }
    format!("{}...", &s[..max_len - 3])
}

/// 将单个 Arrow 数组元素格式化为可读字符串。
pub fn array_value_to_display(arr: &dyn arrow::array::Array, idx: usize, max_len: usize) -> String {
    if arr.is_null(idx) {
        return "NULL".to_string();
    }

    let raw = if let Some(a) = arr.as_any().downcast_ref::<Int64Array>() {
        a.value(idx).to_string()
    } else if let Some(a) = arr.as_any().downcast_ref::<Int32Array>() {
        a.value(idx).to_string()
    } else if let Some(a) = arr.as_any().downcast_ref::<Int16Array>() {
        a.value(idx).to_string()
    } else if let Some(a) = arr.as_any().downcast_ref::<Int8Array>() {
        a.value(idx).to_string()
    } else if let Some(a) = arr.as_any().downcast_ref::<UInt64Array>() {
        a.value(idx).to_string()
    } else if let Some(a) = arr.as_any().downcast_ref::<UInt32Array>() {
        a.value(idx).to_string()
    } else if let Some(a) = arr.as_any().downcast_ref::<UInt16Array>() {
        a.value(idx).to_string()
    } else if let Some(a) = arr.as_any().downcast_ref::<UInt8Array>() {
        a.value(idx).to_string()
    } else if let Some(a) = arr.as_any().downcast_ref::<Float64Array>() {
        a.value(idx).to_string()
    } else if let Some(a) = arr.as_any().downcast_ref::<Float32Array>() {
        a.value(idx).to_string()
    } else if let Some(a) = arr.as_any().downcast_ref::<StringArray>() {
        a.value(idx).to_string()
    } else if let Some(a) = arr.as_any().downcast_ref::<LargeStringArray>() {
        a.value(idx).to_string()
    } else if let Some(a) = arr.as_any().downcast_ref::<BooleanArray>() {
        a.value(idx).to_string()
    } else if let Some(a) = arr.as_any().downcast_ref::<Date32Array>() {
        a.value(idx).to_string()
    } else if let Some(a) = arr.as_any().downcast_ref::<Date64Array>() {
        a.value(idx).to_string()
    } else if let Some(a) = arr.as_any().downcast_ref::<TimestampMillisecondArray>() {
        a.value(idx).to_string()
    } else if let Some(a) = arr.as_any().downcast_ref::<TimestampMicrosecondArray>() {
        a.value(idx).to_string()
    } else if let Some(a) = arr.as_any().downcast_ref::<TimestampNanosecondArray>() {
        a.value(idx).to_string()
    } else if let Some(a) = arr.as_any().downcast_ref::<Decimal128Array>() {
        a.value(idx).to_string()
    } else if let Some(a) = arr.as_any().downcast_ref::<Decimal256Array>() {
        a.value(idx).to_string()
    } else {
        format!("{:?}", arr)
    };

    truncate_cell(&raw, max_len)
}

fn collect_rows(
    batches: &[RecordBatch],
    max_rows: usize,
    max_cell_len: usize,
) -> (Vec<String>, Vec<Vec<String>>) {
    let mut headers = Vec::new();
    let mut rows: Vec<Vec<String>> = Vec::new();

    for batch in batches {
        if headers.is_empty() && batch.num_columns() > 0 {
            headers = batch
                .schema()
                .fields()
                .iter()
                .map(|f| f.name().clone())
                .collect();
        }
        for row_idx in 0..batch.num_rows() {
            if rows.len() >= max_rows {
                return (headers, rows);
            }
            let cells: Vec<String> = (0..batch.num_columns())
                .map(|c| array_value_to_display(batch.column(c).as_ref(), row_idx, max_cell_len))
                .collect();
            rows.push(cells);
        }
    }

    (headers, rows)
}

fn column_widths(headers: &[String], rows: &[Vec<String>], max_cell_len: usize) -> Vec<usize> {
    let ncols = headers.len();
    let mut widths = vec![0usize; ncols];
    for (i, h) in headers.iter().enumerate() {
        widths[i] = h.len().min(max_cell_len);
    }
    for row in rows {
        for (i, cell) in row.iter().enumerate() {
            if i < widths.len() {
                widths[i] = widths[i].max(cell.len().min(max_cell_len));
            }
        }
    }
    widths
}

fn pad_cell(s: &str, width: usize) -> String {
    if s.len() >= width {
        return s.to_string();
    }
    format!("{s:<width$}")
}

fn format_row(cells: &[String], widths: &[usize]) -> String {
    cells
        .iter()
        .zip(widths.iter())
        .map(|(c, w)| pad_cell(c, *w))
        .collect::<Vec<_>>()
        .join(" | ")
}

/// 将对齐 ASCII 表格写入字符串（表头 + 分隔线 + 数据行）。
pub fn format_table(batches: &[RecordBatch], max_rows: usize, max_cell_len: usize) -> String {
    let (headers, rows) = collect_rows(batches, max_rows, max_cell_len);
    if headers.is_empty() {
        return "(0 rows)".to_string();
    }
    if rows.is_empty() {
        return "(0 rows)".to_string();
    }

    let widths = column_widths(&headers, &rows, max_cell_len);
    let header_line = format_row(&headers, &widths);
    let sep = widths
        .iter()
        .map(|w| "-".repeat(*w))
        .collect::<Vec<_>>()
        .join("-+-");

    let mut out = String::new();
    out.push_str("  ");
    out.push_str(&header_line);
    out.push('\n');
    out.push_str("  ");
    out.push_str(&sep);
    out.push('\n');
    for row in &rows {
        out.push_str("  ");
        out.push_str(&format_row(row, &widths));
        out.push('\n');
    }
    out.trim_end().to_string()
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;

    use super::*;

    #[test]
    fn null_and_utf8_display() {
        let arr = StringArray::from(vec![Some("hello"), None]);
        assert_eq!(array_value_to_display(&arr, 0, 120), "hello");
        assert_eq!(array_value_to_display(&arr, 1, 120), "NULL");
    }

    #[test]
    fn truncates_long_strings() {
        let arr = StringArray::from(vec![Some("abcdefghij")]);
        assert_eq!(array_value_to_display(&arr, 0, 5), "ab...");
    }

    #[test]
    fn format_table_has_header_and_separator() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("name", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["A001"])),
                Arc::new(StringArray::from(vec!["Alice"])),
            ],
        )
        .expect("batch");
        let table = format_table(&[batch], 8, 120);
        assert!(table.contains("id"));
        assert!(table.contains("name"));
        assert!(table.contains("-+-"));
        assert!(table.contains("A001"));
        assert!(table.contains("Alice"));
    }
}
