//! 架构合规门禁：ops 不得直接 import Context struct；远程 IO 仅限 read/write。

use std::fs;
use std::path::Path;

const REMOTE_NEEDLES: &[&str] = &[
    "remote_io",
    "RemoteStore",
    "elephant_storage::remote",
];

#[test]
fn join_must_not_import_route_batch() {
    let join_dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("src/operations/join");
    let violations = scan_dir(&join_dir, "route_batch");
    assert!(
        violations.is_empty(),
        "join 不得 import route_batch（hash 路由仅 collect）:\n{}",
        violations.join("\n")
    );
}

#[test]
fn group_by_group_apply_must_not_import_route_batch() {
    let ops_root = Path::new(env!("CARGO_MANIFEST_DIR")).join("src/operations");
    let dirs = ["group_by", "group_apply"];
    let mut violations = Vec::new();
    for dir in dirs {
        let path = ops_root.join(dir);
        if path.is_dir() {
            violations.extend(scan_dir(&path, "route_batch"));
        }
    }
    assert!(
        violations.is_empty(),
        "group_by/group_apply 不得 import route_batch（hash 路由仅 collect）:\n{}",
        violations.join("\n")
    );
}

#[test]
fn ops_must_not_import_context_struct() {
    let ops_src = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let violations = scan_dir(&ops_src, "elephant_context::Context");
    assert!(
        violations.is_empty(),
        "ops 违规 import Context struct:\n{}",
        violations.join("\n")
    );
}

#[test]
fn ops_remote_io_only_in_read_write() {
    let ops_root = Path::new(env!("CARGO_MANIFEST_DIR")).join("src/operations");
    let mut violations = Vec::new();
    scan_remote_violations(&ops_root, &ops_root, &mut violations);
    assert!(
        violations.is_empty(),
        "remote IO 仅允许 read/ 与 write/ 目录:\n{}",
        violations.join("\n")
    );
}

fn scan_remote_violations(root: &Path, dir: &Path, out: &mut Vec<String>) {
    if let Ok(entries) = fs::read_dir(dir) {
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                scan_remote_violations(root, &path, out);
            } else if path.extension().is_some_and(|e| e == "rs") {
                if is_allowed_remote_path(root, &path) {
                    continue;
                }
                if let Ok(content) = fs::read_to_string(&path) {
                    for (i, line) in content.lines().enumerate() {
                        let trimmed = line.trim();
                        if trimmed.starts_with("//") {
                            continue;
                        }
                        if REMOTE_NEEDLES.iter().any(|n| trimmed.contains(n)) {
                            out.push(format!("  {}:{}: {}", path.display(), i + 1, trimmed));
                        }
                    }
                }
            }
        }
    }
}

fn is_allowed_remote_path(ops_root: &Path, file: &Path) -> bool {
    let rel = file.strip_prefix(ops_root).unwrap_or(file);
    let components: Vec<_> = rel.components().collect();
    matches!(
        components.as_slice(),
        [std::path::Component::Normal(a), ..] if *a == "read" || *a == "write"
    )
}

fn scan_dir(dir: &Path, needle: &str) -> Vec<String> {
    let mut out = Vec::new();
    if let Ok(entries) = fs::read_dir(dir) {
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                out.extend(scan_dir(&path, needle));
            } else if path.extension().is_some_and(|e| e == "rs") {
                if let Ok(content) = fs::read_to_string(&path) {
                    for (i, line) in content.lines().enumerate() {
                        let trimmed = line.trim();
                        if trimmed.contains(needle) && !trimmed.starts_with("//") {
                            out.push(format!(
                                "  {}:{}: {}",
                                path.display(),
                                i + 1,
                                trimmed
                            ));
                        }
                    }
                }
            }
        }
    }
    out
}
