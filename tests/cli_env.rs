//! `elephant env` CLI 端到端测试。

use std::fs;
use std::process::Command;

fn elephant() -> Command {
    Command::new(env!("CARGO_BIN_EXE_elephant"))
}

fn temp_workspace(name: &str) -> tempfile::TempDir {
    tempfile::Builder::new()
        .prefix(name)
        .tempdir()
        .expect("tempdir")
}

#[test]
fn cli_env_init_creates_env_toml() {
    let dir = temp_workspace("env_init_");
    let ws = dir.path().to_str().unwrap();
    let out = elephant()
        .args(["env", "init", "--workspace", ws])
        .output()
        .expect("run");
    assert!(out.status.success(), "stderr: {}", String::from_utf8_lossy(&out.stderr));
    let env_path = dir.path().join("env.toml");
    assert!(env_path.exists(), "env.toml should exist");
    let content = fs::read_to_string(&env_path).expect("read env.toml");
    assert!(content.contains("shard_size_mb"), "content: {content}");
}

#[test]
fn cli_env_set_and_get() {
    let dir = temp_workspace("env_set_");
    let ws = dir.path().to_str().unwrap();
    elephant()
        .args(["env", "init", "--workspace", ws])
        .output()
        .expect("init");

    let set_out = elephant()
        .args(["env", "set", "read.threads", "4", "--workspace", ws])
        .output()
        .expect("set");
    assert!(set_out.status.success(), "stderr: {}", String::from_utf8_lossy(&set_out.stderr));

    let get_out = elephant()
        .args(["env", "get", "read.threads", "--workspace", ws])
        .output()
        .expect("get");
    assert!(get_out.status.success(), "stderr: {}", String::from_utf8_lossy(&get_out.stderr));
    let stdout = String::from_utf8_lossy(&get_out.stdout);
    assert_eq!(stdout.trim(), "4");
}

#[test]
fn cli_env_info_shows_fields() {
    let dir = temp_workspace("env_info_");
    let ws = dir.path().to_str().unwrap();
    elephant()
        .args(["env", "init", "--workspace", ws])
        .output()
        .expect("init");

    let out = elephant()
        .args(["env", "info", "--workspace", ws])
        .output()
        .expect("info");
    assert!(out.status.success(), "stderr: {}", String::from_utf8_lossy(&out.stderr));
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(stdout.contains("shard.size.mb"), "stdout: {stdout}");
    assert!(stdout.contains("read.threads"), "stdout: {stdout}");
    assert!(stdout.contains("write.threads"), "stdout: {stdout}");
}

#[test]
fn cli_sql_set_persists_to_env_toml() {
    let dir = temp_workspace("env_sql_set_");
    let ws = dir.path().to_str().unwrap();
    elephant()
        .args(["env", "init", "--workspace", ws])
        .output()
        .expect("init");

    let sql_out = elephant()
        .args([
            "sql",
            "SET elephant.read.threads = 2",
            "--workspace",
            ws,
        ])
        .output()
        .expect("sql set");
    assert!(sql_out.status.success(), "stderr: {}", String::from_utf8_lossy(&sql_out.stderr));

    let content = fs::read_to_string(dir.path().join("env.toml")).expect("read env.toml");
    assert!(
        content.contains("read_threads = 2"),
        "env.toml should contain read_threads = 2, got: {content}"
    );
}

#[test]
fn cli_env_invalid_key_exits_2() {
    let dir = temp_workspace("env_bad_key_");
    let ws = dir.path().to_str().unwrap();
    elephant()
        .args(["env", "init", "--workspace", ws])
        .output()
        .expect("init");

    let out = elephant()
        .args(["env", "set", "not.a.real.key", "1", "--workspace", ws])
        .output()
        .expect("set bad key");
    assert_eq!(out.status.code(), Some(2));
}
