//! 环境初始化（Arrow 版本，简化）。

pub fn setup_polars_env(_config: &elephant_config::config::PipelineConfig) {}
pub fn effective_log_level(cli: Option<&str>, yaml: &str) -> String {
    cli.unwrap_or(yaml).to_string()
}
pub fn effective_log_file<'a>(cli: Option<&'a str>, yaml: Option<&'a str>) -> Option<&'a str> {
    cli.or(yaml)
}
