//! SQL 集成测试（替代 YAML pipeline fixtures）。

#[cfg(test)]
mod tests {
    use elephant_session::{ElephantSession, SqlResult};

    struct TestSession {
        _dir: tempfile::TempDir,
        inner: ElephantSession,
    }

    impl TestSession {
        fn new() -> Self {
            let dir = tempfile::tempdir().expect("tempdir");
            let inner = ElephantSession::builder()
                .workspace(dir.path())
                .build()
                .expect("session");
            Self { _dir: dir, inner }
        }

        fn sql(&self, s: &str) -> Result<SqlResult, elephant_common::error::PipelineError> {
            self.inner.sql(s)
        }

        fn conf(&self) -> elephant_session::RuntimeConfig {
            self.inner.conf()
        }
    }

    fn session() -> TestSession {
        TestSession::new()
    }

    fn session_in_workspace(workspace: &std::path::Path) -> ElephantSession {
        ElephantSession::builder()
            .workspace(workspace)
            .build()
            .expect("session")
    }

    fn fixture(name: &str) -> String {
        std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures")
            .join(name)
            .to_string_lossy()
            .into_owned()
    }

    fn fixture_pattern(pattern: &str) -> String {
        std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures")
            .join(pattern)
            .to_string_lossy()
            .into_owned()
    }

    fn load_temp_table(s: &TestSession, name: &str, path: &str) {
        s.sql(&format!("CREATE TEMP TABLE {name} OPTIONS(path='{path}')"))
            .unwrap();
    }

    fn sql(s: &str) -> Result<SqlResult, elephant_common::error::PipelineError> {
        session().sql(s)
    }

    #[test]
    fn test_type_mapping() {
        use elephant_common::types;
        use arrow::datatypes::DataType;
        assert_eq!(types::str_to_dtype("i64"), Some(DataType::Int64));
        assert_eq!(types::str_to_dtype("str"), Some(DataType::Utf8));
    }

    #[test]
    fn test_show_tables_empty() {
        let dir = tempfile::tempdir().expect("tempdir");
        let s = session_in_workspace(dir.path());
        match s.sql("SHOW TABLES").unwrap() {
            SqlResult::Tables(t) => assert!(t.is_empty()),
            other => panic!("expected tables, got {other:?}"),
        }
    }

    #[test]
    fn test_create_temp_view_and_show() {
        let s = session();
        let path = fixture("orders.csv");
        load_temp_table(&s, "orders", &path);
        s.sql("CREATE TEMP VIEW orders_view AS SELECT * FROM orders")
            .unwrap();
        match s.sql("SHOW TABLES").unwrap() {
            SqlResult::Tables(t) => {
                assert!(t.contains(&"orders".to_string()));
                assert!(t.contains(&"orders_view".to_string()));
            }
            _ => panic!("expected tables"),
        }
    }

    #[test]
    fn test_create_table_with_options() {
        let s = session();
        let path = fixture("orders.csv");
        match s
            .sql(&format!("CREATE TABLE orders OPTIONS(path='{path}')"))
            .unwrap()
        {
            SqlResult::TableCreated {
                name,
                row_count,
                columns,
                ..
            } => {
                assert_eq!(name, "orders");
                assert_eq!(row_count, 14);
                assert!(!columns.is_empty());
            }
            other => panic!("expected TableCreated, got {other:?}"),
        }
        match s.sql("DESCRIBE TABLE orders").unwrap() {
            SqlResult::Schema { name, columns } => {
                assert_eq!(name, "orders");
                assert!(!columns.is_empty());
            }
            _ => panic!("expected schema"),
        }
    }

    #[test]
    fn test_create_table_persist_cross_session_select() {
        let dir = tempfile::tempdir().expect("tempdir");
        let ws = dir.path();
        let path = fixture("orders.csv");
        let s1 = session_in_workspace(ws);
        match s1
            .sql(&format!("CREATE TABLE orders OPTIONS(path='{path}')"))
            .unwrap()
        {
            SqlResult::TableCreated { row_count, .. } => assert_eq!(row_count, 14),
            other => panic!("expected TableCreated, got {other:?}"),
        }
        assert!(ws.join("catalog.toml").exists());
        assert!(ws.join("tables/orders").exists());
        assert!(
            !ws.join("read").exists(),
            "CREATE TABLE 后不应残留 read staging 目录"
        );
        let step_read_leftover = std::fs::read_dir(ws)
            .expect("read workspace")
            .filter_map(|e| e.ok())
            .any(|e| {
                e.file_name()
                    .to_string_lossy()
                    .contains("step_")
                    && e.file_name().to_string_lossy().contains("read")
            });
        assert!(
            !step_read_leftover,
            "不应残留 step_*_read 目录"
        );

        let s2 = session_in_workspace(ws);
        match s2.sql("SHOW TABLES").unwrap() {
            SqlResult::Tables(t) => assert!(t.contains(&"orders".to_string())),
            other => panic!("expected Tables, got {other:?}"),
        }
        match s2.sql("SELECT * FROM orders LIMIT 5").unwrap() {
            SqlResult::DataFrame(df) => {
                assert!(df.collect_file_set().unwrap().row_count().unwrap() > 0);
            }
            other => panic!("expected DataFrame, got {other:?}"),
        }
    }

    #[test]
    fn test_describe_table() {
        let s = session();
        let path = fixture("orders.csv");
        load_temp_table(&s, "orders", &path);
        match s.sql("DESCRIBE TABLE orders").unwrap() {
            SqlResult::Schema { name, columns } => {
                assert_eq!(name, "orders");
                assert!(!columns.is_empty());
            }
            _ => panic!("expected schema"),
        }
    }

    #[test]
    fn test_select_rejects_direct_file_path() {
        let err = sql(&format!("SELECT * FROM '{}'", fixture("orders.csv"))).unwrap_err();
        assert!(
            err.to_string().contains("不支持在 FROM 中直接读取文件路径"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn test_select_from_table() {
        let s = session();
        let path = fixture("orders.csv");
        load_temp_table(&s, "orders", &path);
        match s.sql("SELECT * FROM orders").unwrap() {
            SqlResult::DataFrame(df) => {
                assert!(df.collect_file_set().unwrap().files().len() >= 1);
            }
            _ => panic!("expected dataframe"),
        }
    }

    #[test]
    fn test_select_where_in_list() {
        let s = session();
        let path = fixture("orders.csv");
        load_temp_table(&s, "orders", &path);
        match s
            .sql("SELECT order_id FROM orders WHERE customer IN ('北京客户', '上海客户')")
            .unwrap()
        {
            SqlResult::DataFrame(df) => {
                assert_eq!(df.collect_file_set().unwrap().row_count().unwrap(), 8);
            }
            _ => panic!("expected dataframe"),
        }
    }

    #[test]
    fn test_select_where_in_subquery() {
        let s = session();
        let path = fixture("orders.csv");
        load_temp_table(&s, "orders", &path);
        s.sql("CREATE TEMP TABLE vip AS SELECT customer FROM orders WHERE customer = '北京客户'")
            .unwrap();
        match s
            .sql("SELECT order_id FROM orders WHERE customer IN (SELECT customer FROM vip)")
            .unwrap()
        {
            SqlResult::DataFrame(df) => {
                assert_eq!(df.collect_file_set().unwrap().row_count().unwrap(), 4);
            }
            _ => panic!("expected dataframe"),
        }
    }

    #[test]
    fn test_select_having_in_list() {
        let s = session();
        let path = fixture("orders.csv");
        load_temp_table(&s, "orders", &path);
        match s
            .sql(
                "SELECT customer, count(*) AS n FROM orders GROUP BY customer HAVING count(*) IN (3, 4)",
            )
            .unwrap()
        {
            SqlResult::DataFrame(df) => {
                assert_eq!(df.collect_file_set().unwrap().row_count().unwrap(), 4);
            }
            _ => panic!("expected dataframe"),
        }
    }

    #[test]
    fn test_select_where() {
        let s = session();
        let path = fixture("orders.csv");
        load_temp_table(&s, "orders", &path);
        match s
            .sql("SELECT order_id FROM orders WHERE order_id = 'A001'")
            .unwrap()
        {
            SqlResult::DataFrame(df) => {
                assert!(!df.collect_file_set().unwrap().files().is_empty());
            }
            _ => panic!("expected dataframe"),
        }
    }

    #[test]
    fn test_select_limit() {
        let s = session();
        let path = fixture("orders.csv");
        load_temp_table(&s, "orders", &path);
        s.sql("SELECT * FROM orders LIMIT 3").unwrap();
    }

    #[test]
    fn test_select_distinct() {
        let s = session();
        let path = fixture("orders.csv");
        load_temp_table(&s, "orders", &path);
        s.sql("SELECT DISTINCT customer FROM orders").unwrap();
    }

    #[test]
    fn test_select_order_by() {
        let s = session();
        let path = fixture("orders.csv");
        load_temp_table(&s, "orders", &path);
        s.sql("SELECT * FROM orders ORDER BY order_id").unwrap();
    }

    #[test]
    fn test_join() {
        let s = session();
        let left = fixture("join_left.csv");
        let right = fixture("join_right.csv");
        load_temp_table(&s, "l", &left);
        load_temp_table(&s, "r", &right);
        s.sql("SELECT l.* FROM l INNER JOIN r ON l.id = r.id")
            .unwrap();
    }

    #[test]
    fn test_group_by_count() {
        let s = session();
        let path = fixture("orders.csv");
        load_temp_table(&s, "orders", &path);
        let batches = collect_batches(
            &s,
            "SELECT customer, count(*) FROM orders GROUP BY customer",
        );
        let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(rows, 4, "orders 有 4 个不同 customer");
        assert!(batches[0].schema().index_of("count").is_ok());
    }

    #[test]
    fn test_group_by_sum() {
        let s = session();
        let path = fixture("orders.csv");
        load_temp_table(&s, "orders", &path);
        let batches = collect_batches(
            &s,
            "SELECT customer, sum(price) AS total FROM orders GROUP BY customer",
        );
        let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(rows, 4);
        assert!(batches[0].schema().index_of("total").is_ok());
    }

    #[test]
    fn test_group_by_avg_multi_shard() {
        let dir = tempfile::tempdir().expect("tempdir");
        let inner = ElephantSession::builder()
            .workspace(dir.path())
            .config("shard.size.mb", "1")
            .build()
            .expect("session");
        let s = TestSession {
            _dir: dir,
            inner,
        };
        let path = fixture("orders.csv");
        load_temp_table(&s, "orders", &path);
        let batches = collect_batches(
            &s,
            "SELECT customer, avg(price) AS avg_price FROM orders GROUP BY customer",
        );
        use arrow::array::{Float64Array, StringArray};
        let mut rows: Vec<(String, f64)> = Vec::new();
        for batch in &batches {
            let cust = batch
                .column(batch.schema().index_of("customer").unwrap())
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let avg = batch
                .column(batch.schema().index_of("avg_price").unwrap())
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap();
            for i in 0..batch.num_rows() {
                rows.push((cust.value(i).to_string(), avg.value(i)));
            }
        }
        rows.sort_by(|a, b| a.0.cmp(&b.0));
        let beijing = rows.iter().find(|(c, _)| c == "北京客户").unwrap();
        // 5999 + 499 + 99 + 199 = 6796 / 4 = 1699
        assert!(
            (beijing.1 - 1699.0).abs() < 1e-6,
            "北京客户 avg_price expected 1699.0, got {}",
            beijing.1
        );
    }

    #[test]
    fn test_having_count() {
        let s = session();
        load_temp_table(&s, "orders", &fixture("orders.csv"));
        let batches = collect_batches(
            &s,
            "SELECT customer, count(*) AS n FROM orders GROUP BY customer HAVING count(*) > 3",
        );
        let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(rows, 2, "仅北京客户(4)与上海客户(4)满足 count > 3");
    }

    #[test]
    fn test_count_col_excludes_null() {
        let dir = tempfile::tempdir().expect("tempdir");
        let csv = dir.path().join("nullable.csv");
        std::fs::write(&csv, "g,v\na,1\na,\nb,2\n").unwrap();
        let ws = dir.path().join("ws");
        std::fs::create_dir_all(&ws).unwrap();
        let s = TestSession {
            inner: ElephantSession::builder().workspace(&ws).build().unwrap(),
            _dir: dir,
        };
        load_temp_table(&s, "t", &csv.to_string_lossy());
        let batches = collect_batches(&s, "SELECT g, count(v) AS c FROM t GROUP BY g");
        use arrow::array::{Int64Array, StringArray};
        let batch = &batches[0];
        let g_idx = batch.schema().index_of("g").unwrap();
        let c_idx = batch.schema().index_of("c").unwrap();
        let gs = batch.column(g_idx).as_any().downcast_ref::<StringArray>().unwrap();
        let cs = batch.column(c_idx).as_any().downcast_ref::<Int64Array>().unwrap();
        for i in 0..batch.num_rows() {
            if gs.value(i) == "a" {
                assert_eq!(cs.value(i), 1, "count(v) 应排除 NULL");
            }
        }
    }

    #[test]
    fn test_global_count() {
        let s = session();
        let path = fixture("orders.csv");
        load_temp_table(&s, "orders", &path);
        let batches = collect_batches(&s, "SELECT count(*) AS n FROM orders");
        assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 1);
        let idx = batches[0].schema().index_of("n").unwrap();
        use arrow::array::Int64Array;
        let col = batches[0]
            .column(idx)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(col.value(0), 14);
    }

    #[test]
    fn test_count_one_equals_count_star() {
        let s = session();
        let path = fixture("orders.csv");
        load_temp_table(&s, "orders", &path);
        let star = collect_batches(&s, "SELECT count(*) AS n FROM orders");
        let one = collect_batches(&s, "SELECT count(1) AS n FROM orders");
        use arrow::array::Int64Array;
        let star_idx = star[0].schema().index_of("n").unwrap();
        let one_idx = one[0].schema().index_of("n").unwrap();
        let star_n = star[0]
            .column(star_idx)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0);
        let one_n = one[0]
            .column(one_idx)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0);
        assert_eq!(star_n, one_n);
        assert_eq!(one_n, 14);
    }

    #[test]
    fn test_count_one_with_where_neq() {
        let s = session();
        let path = fixture("orders.csv");
        load_temp_table(&s, "orders", &path);
        let all = collect_batches(&s, "SELECT count(1) AS n FROM orders");
        let filtered = collect_batches(
            &s,
            "SELECT count(1) AS n FROM orders WHERE customer != '北京客户'",
        );
        use arrow::array::Int64Array;
        let all_n = all[0]
            .column(all[0].schema().index_of("n").unwrap())
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0);
        let filtered_n = filtered[0]
            .column(filtered[0].schema().index_of("n").unwrap())
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0);
        assert_eq!(all_n, 14);
        assert!(filtered_n < all_n);
    }

    #[test]
    fn test_scalar_upper() {
        let s = session();
        load_temp_table(&s, "employees", &fixture("employees.csv"));
        let batches = collect_batches(
            &s,
            "SELECT upper(name) AS u FROM employees LIMIT 3",
        );
        assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 3);
        assert!(batches[0].schema().index_of("u").is_ok());
    }

    #[test]
    fn test_arithmetic_select() {
        let s = session();
        load_temp_table(&s, "orders", &fixture("orders.csv"));
        let batches = collect_batches(
            &s,
            "SELECT price * qty AS amount FROM orders LIMIT 5",
        );
        assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 5);
        let idx = batches[0].schema().index_of("amount").unwrap();
        use arrow::array::Float64Array;
        let col = batches[0]
            .column(idx)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        assert_eq!(col.value(0), 5999.0 * 1.0);
    }

    #[test]
    fn test_json_extract_and_explode() {
        let s = session();
        load_temp_table(&s, "structured", &fixture("structured.csv"));
        let batches = collect_batches(
            &s,
            "SELECT json_extract(payload, '$.user.name') AS name FROM structured",
        );
        assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 2);
        let idx = batches[0].schema().index_of("name").unwrap();
        let col = batches[0]
            .column(idx)
            .as_any()
            .downcast_ref::<arrow::array::StringArray>()
            .unwrap();
        assert_eq!(col.value(0), "Alice");

        let exploded = collect_batches(
            &s,
            "SELECT json_explode(payload, '$.items') AS item FROM structured WHERE id = 1",
        );
        assert_eq!(exploded.iter().map(|b| b.num_rows()).sum::<usize>(), 2);
    }

    #[test]
    fn test_explode_json_extract_nested() {
        let s = session();
        load_temp_table(&s, "nested_json", &fixture("nested_json.csv"));
        let batches = collect_batches(
            &s,
            "SELECT explode(json_extract(payload, '$.phonemd5s'), ',') AS md5 FROM nested_json WHERE id = 1",
        );
        assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 3);
        let idx = batches[0].schema().index_of("md5").unwrap();
        let col = batches[0]
            .column(idx)
            .as_any()
            .downcast_ref::<arrow::array::StringArray>()
            .unwrap();
        let mut vals: Vec<&str> = (0..batches[0].num_rows()).map(|i| col.value(i)).collect();
        vals.sort_unstable();
        assert_eq!(vals, vec!["aa", "bb", "cc"]);
    }

    #[test]
    fn test_xml_extract_and_explode() {
        let s = session();
        load_temp_table(&s, "structured", &fixture("structured.csv"));
        let batches = collect_batches(
            &s,
            "SELECT xml_extract(doc, '/root/item[1]') AS first_item FROM structured WHERE id = 1",
        );
        assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 1);
        let idx = batches[0].schema().index_of("first_item").unwrap();
        let col = batches[0]
            .column(idx)
            .as_any()
            .downcast_ref::<arrow::array::StringArray>()
            .unwrap();
        assert_eq!(col.value(0), "A");

        let exploded = collect_batches(
            &s,
            "SELECT xml_explode(doc, '/root/item') AS item FROM structured WHERE id = 1",
        );
        assert_eq!(exploded.iter().map(|b| b.num_rows()).sum::<usize>(), 2);
    }

    #[test]
    fn test_regexp_extract_and_replace() {
        let s = session();
        load_temp_table(&s, "structured", &fixture("structured.csv"));
        let batches = collect_batches(
            &s,
            "SELECT regexp_extract(text, '(\\d{4})-(\\d{2})-(\\d{2})', 2) AS month FROM structured WHERE id = 1",
        );
        let idx = batches[0].schema().index_of("month").or_else(|_| {
            batches[0].schema().index_of("month_g2")
        }).unwrap();
        let col = batches[0]
            .column(idx)
            .as_any()
            .downcast_ref::<arrow::array::StringArray>()
            .unwrap();
        assert_eq!(col.value(0), "05");

        let replaced = collect_batches(
            &s,
            "SELECT regexp_replace(text, '(\\d{4})-(\\d{2})-(\\d{2})', '$3/$2/$1') AS d FROM structured WHERE id = 1",
        );
        let idx = replaced[0].schema().index_of("d").unwrap();
        let col = replaced[0]
            .column(idx)
            .as_any()
            .downcast_ref::<arrow::array::StringArray>()
            .unwrap();
        assert_eq!(col.value(0), "10/05/2024");
    }

    #[test]
    fn test_explode_delimiter() {
        let s = session();
        load_temp_table(&s, "structured", &fixture("structured.csv"));
        let batches = collect_batches(
            &s,
            "SELECT explode(tags, ',') AS tag FROM structured WHERE id = 1",
        );
        assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 2);
    }

    fn collect_batches(s: &TestSession, sql: &str) -> Vec<arrow::record_batch::RecordBatch> {
        collect_batches_session(&s.inner, sql)
    }

    fn collect_batches_session(
        s: &ElephantSession,
        sql: &str,
    ) -> Vec<arrow::record_batch::RecordBatch> {
        match s.sql(sql).unwrap() {
            SqlResult::DataFrame(df) => df.collect_file_set().unwrap().read_all().unwrap(),
            other => panic!("expected DataFrame, got {other:?}"),
        }
    }

    fn cache_shard_mtimes(
        workspace: &std::path::Path,
    ) -> Vec<(std::path::PathBuf, std::time::SystemTime)> {
        let cache_root = workspace.join("cache");
        if !cache_root.is_dir() {
            return Vec::new();
        }
        let mut out = Vec::new();
        for source in std::fs::read_dir(&cache_root)
            .into_iter()
            .flatten()
            .filter_map(|e| e.ok())
        {
            if !source.path().is_dir() {
                continue;
            }
            for stage in std::fs::read_dir(source.path())
                .into_iter()
                .flatten()
                .filter_map(|e| e.ok())
            {
                if !stage.path().is_dir() {
                    continue;
                }
                for shard in std::fs::read_dir(stage.path())
                    .into_iter()
                    .flatten()
                    .filter_map(|e| e.ok())
                {
                    let name = shard.file_name();
                    if !name.to_string_lossy().starts_with("shard_") {
                        continue;
                    }
                    let path = shard.path();
                    if let Ok(meta) = std::fs::metadata(&path) {
                        if let Ok(mtime) = meta.modified() {
                            out.push((path, mtime));
                        }
                    }
                }
            }
        }
        out.sort_by(|a, b| a.0.cmp(&b.0));
        out
    }

    fn cache_stage_dir_count(workspace: &std::path::Path) -> usize {
        let cache_root = workspace.join("cache");
        if !cache_root.is_dir() {
            return 0;
        }
        cache_root
            .read_dir()
            .into_iter()
            .flatten()
            .filter_map(|e| e.ok())
            .filter(|e| e.path().is_dir())
            .map(|source| {
                source
                    .path()
                    .read_dir()
                    .into_iter()
                    .flatten()
                    .filter_map(|e| e.ok())
                    .filter(|e| e.path().is_dir())
                    .count()
            })
            .sum()
    }

    fn workspace_has_step_prefix_dirs(workspace: &std::path::Path) -> bool {
        std::fs::read_dir(workspace)
            .into_iter()
            .flatten()
            .filter_map(|e| e.ok())
            .any(|e| e.file_name().to_string_lossy().starts_with("step_"))
    }

    fn cache_has_manifest(workspace: &std::path::Path) -> bool {
        let cache_root = workspace.join("cache");
        if !cache_root.is_dir() {
            return false;
        }
        for source in std::fs::read_dir(&cache_root).into_iter().flatten().filter_map(|e| e.ok()) {
            for stage in std::fs::read_dir(source.path())
                .into_iter()
                .flatten()
                .filter_map(|e| e.ok())
            {
                if stage.path().join("manifest.json").is_file() {
                    return true;
                }
            }
        }
        false
    }

    #[test]
    fn test_insert_overwrite_table() {
        let s = session();
        let path = fixture("orders.csv");
        load_temp_table(&s, "src", &path);
        s.sql("INSERT OVERWRITE TABLE dst SELECT * FROM src")
            .unwrap();
        match s.sql("SHOW TABLES").unwrap() {
            SqlResult::Tables(t) => assert!(t.contains(&"dst".to_string())),
            _ => panic!("expected tables"),
        }
    }

    #[test]
    fn test_set_shuffle_partitions() {
        let s = session();
        match s.sql("SET elephant.shuffle.partitions = 8").unwrap() {
            SqlResult::Ok(_) => {}
            _ => panic!("expected ok"),
        }
        assert_eq!(s.conf().n_threads, Some(8));
    }

    #[test]
    fn test_transform_default_threads() {
        let s = session();
        assert!(
            s.conf().n_threads.unwrap_or(0) > 1,
            "default n_threads should use available parallelism"
        );
    }

    #[test]
    fn test_transform_parallel_json_explode() {
        use std::io::Write;

        let dir = tempfile::tempdir().expect("tempdir");
        let csv_path = dir.path().join("bulk_json.csv");
        {
            let mut w = std::fs::File::create(&csv_path).expect("create csv");
            writeln!(w, "id,payload").expect("header");
            for i in 0..600 {
                let payload = format!(r#"{{"items":["a{i}","b{i}"]}}"#);
                let escaped = payload.replace('"', "\"\"");
                writeln!(w, "{i},\"{escaped}\"").expect("row");
            }
        }

        let s = ElephantSession::builder()
            .workspace(dir.path())
            .build()
            .expect("session");
        s.sql(&format!(
            "CREATE TEMP TABLE bulk OPTIONS(path='{}')",
            csv_path.display()
        ))
        .unwrap();
        s.sql("SET elephant.shuffle.partitions = 4").unwrap();

        let batches = match s
            .sql("SELECT json_explode(payload, '$.items') AS item FROM bulk")
            .unwrap()
        {
            SqlResult::DataFrame(df) => df.collect_file_set().unwrap().read_all().unwrap(),
            other => panic!("expected DataFrame, got {other:?}"),
        };
        assert_eq!(
            batches.iter().map(|b| b.num_rows()).sum::<usize>(),
            1200,
            "600 rows × 2 items each"
        );
    }

    #[test]
    fn test_read_employees() {
        let s = session();
        load_temp_table(&s, "employees", &fixture("employees.csv"));
        s.sql("SELECT * FROM employees").unwrap();
    }

    #[test]
    fn test_read_sales() {
        let s = session();
        load_temp_table(&s, "sales", &fixture("sales.csv"));
        s.sql("SELECT * FROM sales").unwrap();
    }

    #[test]
    fn test_read_products() {
        let s = session();
        load_temp_table(&s, "products", &fixture("products.csv"));
        s.sql("SELECT * FROM products").unwrap();
    }

    #[test]
    fn test_read_scores() {
        let s = session();
        load_temp_table(&s, "scores", &fixture("scores.csv"));
        s.sql("SELECT * FROM scores").unwrap();
    }

    #[test]
    fn test_union() {
        let s = session();
        let a = fixture("part_a.csv");
        let b = fixture("part_b.csv");
        load_temp_table(&s, "part_a", &a);
        load_temp_table(&s, "part_b", &b);
        s.sql("SELECT * FROM part_a UNION SELECT * FROM part_b")
            .unwrap();
    }

    #[test]
    fn test_filter_numeric_path() {
        let s = session();
        load_temp_table(&s, "with_nulls", &fixture("with_nulls.csv"));
        s.sql("SELECT * FROM with_nulls").unwrap();
    }

    #[test]
    fn test_table_scan_after_register() {
        let s = session();
        let path = fixture("items.csv");
        load_temp_table(&s, "items", &path);
        s.sql("SELECT * FROM items").unwrap();
    }

    #[test]
    fn test_select_columns() {
        let s = session();
        let path = fixture("orders.csv");
        load_temp_table(&s, "orders", &path);
        s.sql("SELECT order_id, customer FROM orders").unwrap();
    }

    #[test]
    fn test_collect_dir_union() {
        let s = session();
        let a = fixture("collect_dir_a.csv");
        let b = fixture("collect_dir_b.csv");
        load_temp_table(&s, "collect_a", &a);
        load_temp_table(&s, "collect_b", &b);
        s.sql("SELECT * FROM collect_a UNION ALL SELECT * FROM collect_b")
            .unwrap();
    }

    #[test]
    fn test_students_join() {
        let s = session();
        let a = fixture("students_a.csv");
        let b = fixture("students_b.csv");
        load_temp_table(&s, "sa", &a);
        load_temp_table(&s, "sb", &b);
        s.sql("SELECT sa.* FROM sa INNER JOIN sb ON sa.id = sb.id")
            .unwrap();
    }

    #[test]
    fn test_regex_content_read() {
        let s = session();
        load_temp_table(&s, "regex_content", &fixture("regex_content.csv"));
        s.sql("SELECT * FROM regex_content").unwrap();
    }

    #[test]
    fn test_no_header_csv() {
        let s = session();
        let path = fixture("no_header.csv");
        s.sql(&format!(
            "CREATE TEMP TABLE no_header OPTIONS(path='{path}', has_header='false', column_names='name,age,salary')"
        ))
        .unwrap();
        match s.sql("SELECT name, age FROM no_header LIMIT 2").unwrap() {
            SqlResult::DataFrame(df) => {
                let preview = df.collect_preview().unwrap();
                assert_eq!(preview.file_set.row_count().unwrap(), 2);
            }
            other => panic!("expected DataFrame, got {other:?}"),
        }
    }

    #[test]
    fn test_no_header_csv_requires_column_names() {
        let s = session();
        let path = fixture("no_header.csv");
        let err = s
            .sql(&format!(
                "CREATE TEMP TABLE bad OPTIONS(path='{path}', has_header='false')"
            ))
            .unwrap_err();
        assert!(
            err.to_string().contains("column_names"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn test_pipe_sep_csv() {
        let s = session();
        load_temp_table(&s, "pipe_sep", &fixture("pipe_sep.csv"));
        s.sql("SELECT * FROM pipe_sep").unwrap();
    }

    #[test]
    fn test_large_shard_read() {
        let s = session();
        load_temp_table(&s, "large_shard", &fixture("large_shard.csv"));
        s.sql("SELECT * FROM large_shard").unwrap();
    }

    #[test]
    fn test_group_by_items() {
        let s = session();
        let path = fixture("items.csv");
        load_temp_table(&s, "items", &path);
        s.sql("SELECT category, count(*) FROM items GROUP BY category")
            .unwrap();
    }

    #[test]
    fn test_sort_limit_scores() {
        let s = session();
        let path = fixture("scores.csv");
        load_temp_table(&s, "scores", &path);
        s.sql("SELECT * FROM scores ORDER BY score LIMIT 5").unwrap();
    }

    #[test]
    fn test_distinct_customers() {
        let s = session();
        let path = fixture("orders.csv");
        load_temp_table(&s, "orders", &path);
        s.sql("SELECT DISTINCT customer FROM orders ORDER BY customer")
            .unwrap();
    }

    #[test]
    fn test_multi_view_pipeline() {
        let s = session();
        let orders = fixture("orders.csv");
        let products = fixture("products.csv");
        load_temp_table(&s, "o", &orders);
        load_temp_table(&s, "p", &products);
        s.sql("SELECT o.order_id FROM o LIMIT 2").unwrap();
        s.sql("SELECT p.name FROM p LIMIT 2").unwrap();
    }

    #[test]
    fn test_insert_into_append() {
        let s = session();
        let path = fixture("part_a.csv");
        load_temp_table(&s, "base", &path);
        s.sql("INSERT INTO TABLE base SELECT * FROM base").unwrap();
    }

    #[test]
    fn test_set_log_level() {
        let s = session();
        s.sql("SET elephant.log.level = debug").unwrap();
        assert_eq!(s.conf().log_level, "debug");
    }

    #[test]
    fn test_stage_cache_hit_transform() {
        let dir = tempfile::tempdir().expect("tempdir");
        let ws = dir.path();
        let s = session_in_workspace(ws);
        let path = fixture("structured.csv");
        s.sql(&format!("CREATE TEMP TABLE structured OPTIONS(path='{path}')"))
            .unwrap();

        let sql =
            "SELECT json_explode(payload, '$.items') AS item FROM structured WHERE id = 1";
        let rows1 = collect_batches_session(&s, sql);
        let mtimes_before = cache_shard_mtimes(ws);
        assert!(
            !mtimes_before.is_empty(),
            "expected cache shards after first transform"
        );

        let rows2 = collect_batches_session(&s, sql);
        let mtimes_after = cache_shard_mtimes(ws);

        assert_eq!(
            mtimes_before, mtimes_after,
            "second identical SELECT should reuse cache without rewriting shards"
        );
        assert_eq!(
            rows1.iter().map(|b| b.num_rows()).sum::<usize>(),
            rows2.iter().map(|b| b.num_rows()).sum::<usize>()
        );
        assert_eq!(rows1.iter().map(|b| b.num_rows()).sum::<usize>(), 2);
    }

    #[test]
    fn test_stage_cache_different_stages() {
        let dir = tempfile::tempdir().expect("tempdir");
        let ws = dir.path();
        let s = session_in_workspace(ws);
        let path = fixture("structured.csv");
        s.sql(&format!("CREATE TEMP TABLE structured OPTIONS(path='{path}')"))
            .unwrap();

        collect_batches_session(
            &s,
            "SELECT json_extract(payload, '$.user.name') AS name FROM structured WHERE id = 1",
        );
        collect_batches_session(
            &s,
            "SELECT json_explode(payload, '$.items') AS item FROM structured WHERE id = 1",
        );

        assert!(
            cache_stage_dir_count(ws) >= 2,
            "filter/transform stages should land in distinct cache/{{source_key}}/{{stage_key}}/ dirs"
        );
    }

    #[test]
    fn test_no_step_prefix_dirs() {
        let dir = tempfile::tempdir().expect("tempdir");
        let ws = dir.path();
        let s = session_in_workspace(ws);
        let path = fixture("orders.csv");
        s.sql(&format!("CREATE TEMP TABLE orders OPTIONS(path='{path}')"))
            .unwrap();

        s.sql("SELECT order_id, customer FROM orders LIMIT 5")
            .unwrap();

        assert!(
            !workspace_has_step_prefix_dirs(ws),
            "SQL SELECT with cache enabled should not create step_* dirs at workspace root"
        );
        assert!(
            cache_has_manifest(ws),
            "expected cache manifests under cache/"
        );
    }

    #[test]
    fn test_cache_disabled() {
        let dir = tempfile::tempdir().expect("tempdir");
        let ws = dir.path();
        let s = session_in_workspace(ws);
        s.sql("SET elephant.cache.enabled = false").unwrap();
        assert!(!s.conf().cache_enabled);

        let path = fixture("orders.csv");
        s.sql(&format!("CREATE TEMP TABLE orders OPTIONS(path='{path}')"))
            .unwrap();
        let batches = collect_batches_session(&s, "SELECT order_id FROM orders LIMIT 3");
        assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 3);
        assert!(
            !cache_has_manifest(ws),
            "cache disabled: SELECT should not write cache manifests"
        );
    }

    #[test]
    fn test_create_table_select_export_csv() {
        let dir = tempfile::tempdir().expect("tempdir");
        let s = session_in_workspace(dir.path());
        let src = fixture("orders.csv");
        s.sql(&format!("CREATE TEMP TABLE orders OPTIONS(path='{src}')"))
            .unwrap();

        let out = dir.path().join("export.csv");
        match s
            .sql(&format!(
                "CREATE TABLE out OPTIONS(path='{}') SELECT order_id FROM orders LIMIT 4",
                out.display()
            ))
            .unwrap()
        {
            SqlResult::Exported {
                name,
                format,
                row_count,
                ..
            } => {
                assert_eq!(name, "out");
                assert_eq!(format, "csv");
                assert_eq!(row_count, 4);
            }
            other => panic!("expected Exported, got {other:?}"),
        }
        assert!(out.is_file());
        match s.sql("SHOW TABLES").unwrap() {
            SqlResult::Tables(t) => assert!(!t.contains(&"out".to_string())),
            other => panic!("expected Tables, got {other:?}"),
        }
        let ws = dir.path();
        assert!(
            !workspace_has_step_prefix_dirs(ws),
            "export should not create step_* dirs at workspace root"
        );
        assert!(cache_has_manifest(ws), "export should write stage cache manifests");
    }

    #[test]
    fn test_create_table_select_export_parquet() {
        let dir = tempfile::tempdir().expect("tempdir");
        let s = session_in_workspace(dir.path());
        let src = fixture("orders.csv");
        s.sql(&format!("CREATE TEMP TABLE orders OPTIONS(path='{src}')"))
            .unwrap();

        let out = dir.path().join("export.parquet");
        match s
            .sql(&format!(
                "CREATE TABLE out OPTIONS(path='{}') AS SELECT customer FROM orders",
                out.display()
            ))
            .unwrap()
        {
            SqlResult::Exported { format, .. } => assert_eq!(format, "parquet"),
            other => panic!("expected Exported, got {other:?}"),
        }
        assert!(out.is_file());
    }

    #[test]
    fn test_create_table_select_export_invalid_ext() {
        let dir = tempfile::tempdir().expect("tempdir");
        let s = session_in_workspace(dir.path());
        let src = fixture("orders.csv");
        s.sql(&format!("CREATE TEMP TABLE orders OPTIONS(path='{src}')"))
            .unwrap();

        let err = s
            .sql("CREATE TABLE out OPTIONS(path='/tmp/x.json') SELECT * FROM orders")
            .unwrap_err();
        assert!(
            err.to_string().contains("unsupported export format"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn test_create_table_as_select_still_registers() {
        let dir = tempfile::tempdir().expect("tempdir");
        let ws = dir.path();
        let s = session_in_workspace(ws);
        let src = fixture("orders.csv");
        s.sql(&format!("CREATE TEMP TABLE orders OPTIONS(path='{src}')"))
            .unwrap();

        match s
            .sql("CREATE TABLE saved AS SELECT order_id FROM orders LIMIT 2")
            .unwrap()
        {
            SqlResult::TableCreated { name, row_count, .. } => {
                assert_eq!(name, "saved");
                assert_eq!(row_count, 2);
            }
            other => panic!("expected TableCreated, got {other:?}"),
        }
        assert!(ws.join("tables/saved").exists());
    }

    fn count_rows_session(s: &ElephantSession, sql: &str) -> usize {
        collect_batches_session(s, sql)
            .iter()
            .map(|b| b.num_rows())
            .sum()
    }

    #[test]
    fn test_tablesample_rows() {
        let s = session();
        let path = fixture("orders.csv");
        load_temp_table(&s, "orders", &path);
        assert_eq!(
            count_rows_session(&s.inner, "SELECT order_id FROM orders TABLESAMPLE (5 ROWS)"),
            5
        );
    }

    #[test]
    fn test_tablesample_percent() {
        let s = session();
        let path = fixture("orders.csv");
        load_temp_table(&s, "orders", &path);
        let rows = count_rows_session(
            &s.inner,
            "SELECT order_id FROM orders TABLESAMPLE (50 PERCENT)",
        );
        assert_eq!(rows, 7, "50% of 14 orders rows");
    }

    #[test]
    fn test_tablesample_not_per_shard() {
        use std::io::Write;

        let dir = tempfile::tempdir().expect("tempdir");
        let csv_path = dir.path().join("many.csv");
        {
            let mut w = std::fs::File::create(&csv_path).expect("create csv");
            writeln!(w, "id").expect("header");
            for i in 0..200 {
                writeln!(w, "{i}").expect("row");
            }
        }
        let s = session_in_workspace(dir.path());
        s.sql(&format!(
            "CREATE TEMP TABLE many OPTIONS(path='{}')",
            csv_path.display()
        ))
        .unwrap();
        s.sql("SET elephant.shuffle.partitions = 4").unwrap();
        assert_eq!(
            count_rows_session(&s, "SELECT id FROM many TABLESAMPLE (3 ROWS)"),
            3,
            "global sample must return exactly 3 rows, not 3 per shard"
        );
    }

    #[test]
    fn test_export_with_subquery() {
        let dir = tempfile::tempdir().expect("tempdir");
        let s = session_in_workspace(dir.path());
        let src = fixture("orders.csv");
        s.sql(&format!("CREATE TEMP TABLE orders OPTIONS(path='{src}')"))
            .unwrap();

        let out = dir.path().join("sub_export.csv");
        match s
            .sql(&format!(
                "CREATE TABLE out OPTIONS(path='{}') AS \
                 SELECT order_id FROM (SELECT order_id, customer FROM orders) sub LIMIT 4",
                out.display()
            ))
            .unwrap()
        {
            SqlResult::Exported { row_count, .. } => assert_eq!(row_count, 4),
            other => panic!("expected Exported, got {other:?}"),
        }
        assert!(out.is_file());
        assert!(
            !workspace_has_step_prefix_dirs(dir.path()),
            "subquery export should not create step_* dirs"
        );
    }

    #[test]
    fn test_export_cache_hit() {
        let dir = tempfile::tempdir().expect("tempdir");
        let ws = dir.path();
        let s = session_in_workspace(ws);
        let src = fixture("orders.csv");
        s.sql(&format!("CREATE TEMP TABLE orders OPTIONS(path='{src}')"))
            .unwrap();

        let out1 = ws.join("export1.csv");
        let out2 = ws.join("export2.csv");
        let export_sql = |path: &std::path::Path| {
            s.sql(&format!(
                "CREATE TABLE out OPTIONS(path='{}') SELECT order_id FROM orders LIMIT 4",
                path.display()
            ))
            .unwrap()
        };

        match export_sql(&out1) {
            SqlResult::Exported { row_count, .. } => assert_eq!(row_count, 4),
            other => panic!("expected Exported, got {other:?}"),
        }
        let mtimes_before = cache_shard_mtimes(ws);
        assert!(!mtimes_before.is_empty(), "expected cache shards after first export");

        match export_sql(&out2) {
            SqlResult::Exported { row_count, .. } => assert_eq!(row_count, 4),
            other => panic!("expected Exported, got {other:?}"),
        }
        let mtimes_after = cache_shard_mtimes(ws);
        assert_eq!(
            mtimes_before, mtimes_after,
            "second identical export SELECT should reuse cache without rewriting shards"
        );
        assert!(
            !workspace_has_step_prefix_dirs(ws),
            "export cache hit path should not create step_* dirs"
        );
    }

    #[test]
    fn test_export_with_tablesample() {
        let dir = tempfile::tempdir().expect("tempdir");
        let s = session_in_workspace(dir.path());
        let src = fixture("orders.csv");
        s.sql(&format!("CREATE TEMP TABLE orders OPTIONS(path='{src}')"))
            .unwrap();

        let out = dir.path().join("sample_export.csv");
        match s
            .sql(&format!(
                "CREATE TABLE out OPTIONS(path='{}') SELECT order_id FROM orders TABLESAMPLE (6 ROWS)",
                out.display()
            ))
            .unwrap()
        {
            SqlResult::Exported { row_count, format, .. } => {
                assert_eq!(row_count, 6);
                assert_eq!(format, "csv");
            }
            other => panic!("expected Exported, got {other:?}"),
        }
        assert!(out.is_file());
        assert!(
            !workspace_has_step_prefix_dirs(dir.path()),
            "TABLESAMPLE export should not create step_* dirs"
        );
    }

    #[test]
    fn test_create_table_glob_single_level() {
        let s = session();
        let pattern = fixture_pattern("collect_dir_*.csv");
        match s
            .sql(&format!("CREATE TEMP TABLE merged OPTIONS(path='{pattern}')"))
            .unwrap()
        {
            SqlResult::TableCreated { row_count, .. } => assert_eq!(row_count, 5),
            other => panic!("expected TableCreated, got {other:?}"),
        }
        assert_eq!(
            count_rows_session(&s.inner, "SELECT count(*) AS n FROM merged"),
            1
        );
        let rows = count_rows_session(&s.inner, "SELECT name FROM merged");
        assert_eq!(rows, 5);
    }

    #[test]
    fn test_create_table_glob_recursive() {
        let s = session();
        let pattern = fixture_pattern("glob_recursive/**/*_aa.csv");
        match s
            .sql(&format!("CREATE TEMP TABLE nested OPTIONS(path='{pattern}')"))
            .unwrap()
        {
            SqlResult::TableCreated { row_count, .. } => assert_eq!(row_count, 2),
            other => panic!("expected TableCreated, got {other:?}"),
        }
        assert_eq!(
            count_rows_session(&s.inner, "SELECT name FROM nested"),
            2
        );
    }

    #[test]
    fn test_create_table_select_literal() {
        let s = session();
        let path = fixture("orders.csv");
        s.sql(&format!("CREATE TEMP TABLE src OPTIONS(path='{path}')"))
            .unwrap();
        match s
            .sql("CREATE TEMP TABLE aa SELECT 'aa' AS bb, customer FROM src")
            .unwrap()
        {
            SqlResult::TableCreated { row_count, columns, .. } => {
                assert_eq!(row_count, 14);
                assert!(columns.iter().any(|(c, _)| c == "bb"));
                assert!(columns.iter().any(|(c, _)| c == "customer"));
            }
            other => panic!("expected TableCreated, got {other:?}"),
        }
        let batches = collect_batches_session(
            &s.inner,
            "SELECT bb, customer FROM aa LIMIT 3",
        );
        assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 3);
        use arrow::array::StringArray;
        let col = batches[0]
            .column_by_name("bb")
            .expect("bb column")
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("string array");
        assert_eq!(col.value(0), "aa");
    }

    #[test]
    fn test_insert_into_literal() {
        let s = session();
        let path = fixture("orders.csv");
        s.sql(&format!("CREATE TEMP TABLE src OPTIONS(path='{path}')"))
            .unwrap();
        s.sql("CREATE TEMP TABLE aa SELECT 'aa' AS bb, customer FROM src LIMIT 4")
            .unwrap();
        let before = count_rows_session(&s.inner, "SELECT bb FROM aa");
        assert_eq!(before, 4);
        s.sql("INSERT INTO aa SELECT 'xx' bb, customer FROM src LIMIT 2")
            .unwrap();
        let after = count_rows_session(&s.inner, "SELECT bb FROM aa");
        assert_eq!(after, 2);
        use arrow::array::StringArray;
        let batches = collect_batches_session(&s.inner, "SELECT bb FROM aa");
        let col = batches[0]
            .column_by_name("bb")
            .expect("bb column")
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("string array");
        assert_eq!(col.value(0), "xx");
        assert_eq!(col.value(1), "xx");
    }

    fn string_column_values(
        batches: &[arrow::record_batch::RecordBatch],
        col: &str,
    ) -> Vec<String> {
        use arrow::array::StringArray;
        batches
            .iter()
            .flat_map(|b| {
                let arr = b
                    .column_by_name(col)
                    .expect("column")
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .expect("string");
                (0..b.num_rows()).map(|i| arr.value(i).to_string())
            })
            .collect()
    }

    #[test]
    fn test_create_table_glob_columns_sequential() {
        let s = session();
        let pattern = fixture_pattern("collect_dir_*.csv");
        match s
            .sql(&format!(
                "CREATE TEMP TABLE t OPTIONS(path='{pattern}', glob_columns='suffix,region')"
            ))
            .unwrap()
        {
            SqlResult::TableCreated { columns, .. } => {
                assert!(columns.iter().any(|(c, _)| c == "suffix"));
                assert!(columns.iter().any(|(c, _)| c == "region"));
            }
            other => panic!("expected TableCreated, got {other:?}"),
        }
        let suffix = string_column_values(
            &collect_batches_session(&s.inner, "SELECT suffix FROM t ORDER BY suffix"),
            "suffix",
        );
        assert!(suffix.contains(&"a".to_string()));
        assert!(suffix.contains(&"b".to_string()));
        let region = string_column_values(
            &collect_batches_session(&s.inner, "SELECT region FROM t"),
            "region",
        );
        assert!(region.iter().all(|v| v.is_empty()));
    }

    #[test]
    fn test_create_table_glob_columns_indexed() {
        let s = session();
        let pattern = fixture_pattern("collect_dir_*.csv");
        s.sql(&format!(
            "CREATE TEMP TABLE t OPTIONS(path='{pattern}', glob_columns='0:suffix')"
        ))
        .unwrap();
        let suffix = string_column_values(
            &collect_batches_session(&s.inner, "SELECT suffix FROM t"),
            "suffix",
        );
        assert_eq!(suffix.len(), 5);
        assert!(suffix.iter().all(|v| v == "a" || v == "b"));
        assert!(suffix.contains(&"a".to_string()));
        assert!(suffix.contains(&"b".to_string()));
    }

    #[test]
    fn test_create_table_glob_columns_all() {
        let s = session();
        let pattern = fixture_pattern("collect_dir_*.csv");
        s.sql(&format!(
            "CREATE TEMP TABLE t OPTIONS(path='{pattern}', glob_columns=true)"
        ))
        .unwrap();
        let vals = string_column_values(
            &collect_batches_session(&s.inner, "SELECT _glob_0 FROM t"),
            "_glob_0",
        );
        assert_eq!(vals.len(), 5);
        assert!(vals.iter().all(|v| v == "a" || v == "b"));
        assert!(vals.contains(&"a".to_string()));
        assert!(vals.contains(&"b".to_string()));
    }
}
