//! `elephant run` CLI tests.

use std::process::Command;

fn elephant() -> Command {
    Command::new(env!("CARGO_BIN_EXE_elephant"))
}

#[test]
fn cli_run_dry_run_collect_basic() {
    let manifest = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let yaml = manifest.join("tests/pipelines/collect_basic.yaml");
    let out = elephant()
        .args([
            "run",
            yaml.to_str().unwrap(),
            "--dry-run",
            "-y",
            "--workspace",
            manifest.join(".workspace_run_test").to_str().unwrap(),
        ])
        .output()
        .expect("run");
    assert!(
        out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let stdout = String::from_utf8_lossy(&out.stdout);
    let combined = format!("{stdout}{}", String::from_utf8_lossy(&out.stderr));
    assert!(
        combined.contains("read")
            || combined.contains("collect")
            || combined.contains("未发现问题")
            || combined.contains("预执行"),
        "expected pipeline dry-run output: {combined}"
    );
}

#[test]
fn cli_run_sql_pipeline() {
    let manifest = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let yaml = manifest.join("tests/pipelines/sql_basic.yaml");
    let ws = manifest.join(".workspace_sql_run_test");
    let out_path = manifest.join("output/test_sql_pipeline.csv");
    let _ = std::fs::remove_file(&out_path);

    let out = elephant()
        .current_dir(&manifest)
        .args([
            "run",
            yaml.to_str().unwrap(),
            "-y",
            "--workspace",
            ws.to_str().unwrap(),
        ])
        .output()
        .expect("run");
    assert!(
        out.status.success(),
        "stderr: {}\nstdout: {}",
        String::from_utf8_lossy(&out.stderr),
        String::from_utf8_lossy(&out.stdout)
    );
    assert!(out_path.exists(), "expected output csv at {}", out_path.display());
}
