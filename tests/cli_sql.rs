//! `elephant sql` CLI 端到端 smoke tests。

use std::process::Command;

fn elephant() -> Command {
    Command::new(env!("CARGO_BIN_EXE_elephant"))
}

#[test]
fn cli_no_subcommand_exits_2() {
    let out = elephant().output().expect("run elephant");
    assert_eq!(out.status.code(), Some(2));
}

#[test]
fn cli_sql_show_tables_positional() {
    let out = elephant()
        .args(["sql", "SHOW TABLES"])
        .output()
        .expect("run");
    assert!(out.status.success(), "stderr: {}", String::from_utf8_lossy(&out.stderr));
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(stdout.contains("(empty)"), "stdout: {stdout}");
}

#[test]
fn cli_sql_show_tables_from_file() {
    let sql_file = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/show_tables.sql");
    let out = elephant()
        .args(["sql", "-f", sql_file.to_str().unwrap()])
        .output()
        .expect("run");
    assert!(out.status.success(), "stderr: {}", String::from_utf8_lossy(&out.stderr));
}

#[test]
fn cli_sql_show_tables_from_stdin() {
    let out = elephant()
        .args(["sql"])
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .and_then(|mut child| {
            use std::io::Write;
            if let Some(mut stdin) = child.stdin.take() {
                stdin.write_all(b"SHOW TABLES")?;
            }
            child.wait_with_output()
        })
        .expect("run");
    assert!(out.status.success(), "stderr: {}", String::from_utf8_lossy(&out.stderr));
}

#[test]
fn cli_sql_invalid_exits_1() {
    let out = elephant()
        .args(["sql", "NOT VALID SQL AT ALL"])
        .output()
        .expect("run");
    assert_eq!(out.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("ERROR"), "stderr: {stderr}");
}

#[test]
fn cli_sql_no_input_exits_2() {
    let out = elephant().args(["sql"]).output().expect("run");
    assert_eq!(out.status.code(), Some(2));
}

#[test]
fn cli_sql_tui_with_sql_exits_2() {
    let out = elephant()
        .args(["sql", "--tui", "SHOW TABLES"])
        .output()
        .expect("run");
    assert_eq!(out.status.code(), Some(2));
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("--tui"), "stderr: {stderr}");
}

#[test]
fn cli_sql_select_table_preview() {
    let dir = tempfile::tempdir().expect("tempdir");
    let ws = dir.path().to_str().unwrap();
    let path = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/orders.csv");
    let create = format!("CREATE TABLE orders OPTIONS(path='{}')", path.display());
    let create_out = elephant()
        .args(["sql", "--workspace", ws, &create])
        .output()
        .expect("create");
    assert!(
        create_out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&create_out.stderr)
    );

    let out = elephant()
        .args([
            "sql",
            "--workspace",
            ws,
            "SELECT order_id, customer FROM orders LIMIT 3",
        ])
        .output()
        .expect("select");
    assert!(
        out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(stdout.contains("order_id | customer"), "stdout: {stdout}");
    assert!(stdout.contains("-+-"), "stdout: {stdout}");
    assert!(stdout.contains("A001"), "stdout: {stdout}");
    assert!(!stdout.contains("=?"), "stdout: {stdout}");
    assert!(stdout.contains("LIMIT 3"), "stdout: {stdout}");
}

#[test]
fn cli_sql_select_limit_10_shows_ten_rows() {
    let dir = tempfile::tempdir().expect("tempdir");
    let ws = dir.path().to_str().unwrap();
    let path = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/orders.csv");
    let create = format!("CREATE TABLE orders OPTIONS(path='{}')", path.display());
    elephant()
        .args(["sql", "--workspace", ws, &create])
        .output()
        .expect("create");

    let out = elephant()
        .args([
            "sql",
            "--workspace",
            ws,
            "SELECT order_id FROM orders LIMIT 10",
        ])
        .output()
        .expect("select");
    assert!(
        out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(
        stdout.contains("10 row(s) (LIMIT 10)"),
        "stdout: {stdout}"
    );
}
