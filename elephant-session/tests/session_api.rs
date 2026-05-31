//! ElephantSession API smoke tests.

use elephant_session::{ElephantSession, JoinType, SaveMode, SqlResult};

fn fixture(name: &str) -> String {
    std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../tests/fixtures")
        .join(name)
        .to_string_lossy()
        .into_owned()
}

#[test]
fn session_builder_lazy_plans_and_registry() {
    let session = ElephantSession::builder()
        .app_name("test")
        .workspace("/tmp/elephant_session_test")
        .build()
        .expect("build session");

    let csv = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../tests/fixtures/orders.csv");
    let df = session
        .read()
        .csv(csv.to_string_lossy())
        .expect("read csv");

    df.create_or_replace_temp_view("orders")
        .expect("register temp view");

    let names = session.catalog().list_tables("default").expect("list");
    assert!(names.contains(&"orders".to_string()));

    let other = session.table("orders").expect("table lookup");
    let _joined = df
        .join(&other, &["order_id"], JoinType::Inner)
        .expect("join plan");
    let _sorted = df.order_by(&["order_id"]).expect("sort plan");
    let _distinct = df.distinct().expect("distinct plan");
    let _grouped = df.group_by(&["customer"]).count().expect("group count plan");

    let _writer = df.write().mode(SaveMode::Overwrite);
}

#[test]
fn session_sql_show_describe_set_insert() {
    let dir = tempfile::tempdir().expect("tempdir");
    let session = ElephantSession::builder()
        .app_name("sql-smoke")
        .workspace(dir.path())
        .build()
        .expect("build");

    match session.sql("SHOW TABLES").unwrap() {
        SqlResult::Tables(t) => assert!(t.is_empty()),
        _ => panic!("expected SHOW TABLES"),
    }

    let path = fixture("orders.csv");
    session
        .sql(&format!("CREATE TEMP TABLE orders OPTIONS(path='{path}')"))
        .unwrap();

    match session.sql("DESCRIBE TABLE orders").unwrap() {
        SqlResult::Schema { name, columns } => {
            assert_eq!(name, "orders");
            assert!(!columns.is_empty());
        }
        _ => panic!("expected DESCRIBE"),
    }

    session.sql("SET elephant.shuffle.partitions = 4").unwrap();
    assert_eq!(session.conf().n_threads, Some(4));

    session
        .sql("INSERT OVERWRITE TABLE out SELECT * FROM orders")
        .unwrap();
    match session.sql("SHOW TABLES").unwrap() {
        SqlResult::Tables(t) => assert!(t.contains(&"out".to_string())),
        _ => panic!("expected tables"),
    }

    match session.sql("DROP TABLE out").unwrap() {
        SqlResult::Ok(msg) => assert!(msg.contains("Dropped table 'out'"), "msg: {msg}"),
        _ => panic!("expected DROP TABLE ok"),
    }
    match session.sql("SHOW TABLES").unwrap() {
        SqlResult::Tables(t) => assert!(!t.contains(&"out".to_string())),
        _ => panic!("expected SHOW TABLES after drop"),
    }
    assert!(
        !dir.path().join("tables/out").exists(),
        "persisted table dir should be removed"
    );

    session.sql("DROP TABLE IF EXISTS missing").unwrap();

    session.sql("DROP TABLE orders").unwrap();
    match session.sql("SHOW TABLES").unwrap() {
        SqlResult::Tables(t) => assert!(t.is_empty()),
        _ => panic!("expected empty tables after dropping temp"),
    }
}
