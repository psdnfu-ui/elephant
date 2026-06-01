//! 从 glob 模式与文件路径提取通配符捕获值。

use std::path::Path;

use regex::Regex;

use elephant_common::error::PipelineError;

/// 模式中 `*` / `?` / `**` 通配符个数（从左到右编号）。
pub fn glob_wildcard_count(pattern: &str) -> usize {
    let chars: Vec<char> = pattern.chars().collect();
    let mut i = 0;
    let mut count = 0;
    while i < chars.len() {
        if chars[i] == '*' {
            if i + 1 < chars.len() && chars[i + 1] == '*' {
                count += 1;
                i += 2;
            } else {
                count += 1;
                i += 1;
            }
        } else if chars[i] == '?' {
            count += 1;
            i += 1;
        } else {
            i += 1;
        }
    }
    count
}

/// 对单个文件返回全部捕获值，长度 = 通配符个数；匹配失败或某一档无捕获则为 `""`。
pub fn glob_captures(pattern: &str, file_path: &Path) -> Result<Vec<String>, PipelineError> {
    let n = glob_wildcard_count(pattern);
    if n == 0 {
        return Ok(vec![]);
    }
    let re = build_glob_regex(pattern)?;
    let path_str = normalize_path_str(file_path);
    let Some(caps) = re.captures(&path_str) else {
        return Ok(vec![String::new(); n]);
    };
    Ok((1..=n)
        .map(|i| {
            caps.get(i)
                .map(|m| m.as_str().to_string())
                .unwrap_or_default()
        })
        .collect())
}

fn normalize_path_str(path: &Path) -> String {
    path.to_string_lossy().replace('\\', "/")
}

fn build_glob_regex(pattern: &str) -> Result<Regex, PipelineError> {
    let chars: Vec<char> = pattern.chars().collect();
    let mut re = String::from("^");
    let mut i = 0;
    while i < chars.len() {
        if chars[i] == '*' && i + 1 < chars.len() && chars[i + 1] == '*' {
            re.push_str("(.*)");
            i += 2;
        } else if chars[i] == '*' {
            re.push_str("([^/]*)");
            i += 1;
        } else if chars[i] == '?' {
            re.push_str("([^/])");
            i += 1;
        } else {
            let start = i;
            while i < chars.len() && chars[i] != '*' && chars[i] != '?' {
                i += 1;
            }
            let lit: String = chars[start..i].iter().collect();
            re.push_str(&regex::escape(&lit));
        }
    }
    re.push('$');
    Regex::new(&re).map_err(|e| PipelineError::Config(format!("glob 捕获模式无效 '{pattern}': {e}")))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;

    fn fixtures_dir() -> PathBuf {
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../tests/fixtures")
    }

    #[test]
    fn wildcard_count_single_and_double_star() {
        assert_eq!(glob_wildcard_count("collect_dir_*.csv"), 1);
        assert_eq!(glob_wildcard_count("data/*/part_*.csv"), 2);
        assert_eq!(glob_wildcard_count("glob_recursive/**/*_aa.csv"), 2);
    }

    #[test]
    fn captures_single_wildcard_in_filename() {
        let pattern = fixtures_dir().join("collect_dir_*.csv");
        let file = fixtures_dir().join("collect_dir_a.csv");
        let caps = glob_captures(&pattern.to_string_lossy(), &file).expect("capture");
        assert_eq!(caps, vec!["a".to_string()]);
    }

    #[test]
    fn captures_two_wildcards() {
        let dir = tempfile::tempdir().expect("tempdir");
        let base = dir.path();
        let file = base.join("glob_nested/2024/part_x.csv");
        std::fs::create_dir_all(file.parent().unwrap()).expect("mkdir");
        std::fs::write(&file, "id\n1\n").expect("write");
        let pattern = format!("{}/glob_nested/*/part_*.csv", base.display());
        let caps = glob_captures(&pattern, &file).expect("capture");
        assert_eq!(caps, vec!["2024".to_string(), "x".to_string()]);
    }

    #[test]
    fn captures_no_match_returns_empty() {
        let pattern = fixtures_dir().join("collect_dir_*.csv");
        let file = fixtures_dir().join("orders.csv");
        let caps = glob_captures(&pattern.to_string_lossy(), &file).expect("capture");
        assert_eq!(caps, vec![String::new()]);
    }

    #[test]
    fn sequential_extra_column_gets_empty_via_get() {
        let pattern = fixtures_dir().join("collect_dir_*.csv");
        let file = fixtures_dir().join("collect_dir_a.csv");
        let caps = glob_captures(&pattern.to_string_lossy(), &file).expect("capture");
        assert_eq!(caps.get(1).map(String::as_str), None);
    }
}
