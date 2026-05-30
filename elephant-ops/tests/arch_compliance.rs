//! 架构合规门禁：ops 不得直接 import Context struct。

use std::fs;
use std::path::Path;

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
