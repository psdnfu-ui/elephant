//! 环境初始化：Polars 临时目录、线程数、低内存模式。
//!
//! split from executor.rs (v0.15.1)

use elephant_interface::config::PipelineConfig;

/// 设置 Polars 运行环境：临时目录、线程数、低内存模式。
/// 返回实际生效的线程数。
pub fn setup_polars_env(config: &PipelineConfig) -> usize {
    if let Some(ref temp_dir) = config.execution.temp_dir {
        unsafe { std::env::set_var("POLARS_TEMP_DIR", temp_dir); }
        eprintln!("临时目录: {temp_dir}");
    }

    let n_threads = if let Some(n) = config.execution.n_threads {
        unsafe { std::env::set_var("POLARS_MAX_THREADS", n.to_string()); }
        if let Err(e) = rayon::ThreadPoolBuilder::new()
            .num_threads(n)
            .build_global()
        {
            eprintln!("  注意: 全局线程池已初始化，忽略线程数设置 ({e})");
        } else {
            eprintln!("线程数: {n}");
        }
        n
    } else {
        rayon::current_num_threads()
    };

    if config.execution.low_memory {
        eprintln!("低内存模式: 已启用");
    }

    n_threads
}

/// 解析有效日志级别：CLI > 环境变量 > YAML > 默认。
/// 返回拥有的 String 以避免临时值生命周期问题。
pub fn effective_log_level(
    cli_log_level: Option<&str>,
    config_log_level: &str,
) -> String {
    std::env::var("ELEPHANT_LOG_LEVEL")
        .ok()
        .or_else(|| cli_log_level.map(|s| s.to_string()))
        .unwrap_or_else(|| config_log_level.to_string())
}

/// 解析有效日志文件路径：CLI > 环境变量 > YAML。
pub fn effective_log_file(
    cli_log_file: Option<&str>,
    config_log_file: Option<&str>,
) -> Option<String> {
    std::env::var("ELEPHANT_LOG_FILE")
        .ok()
        .or_else(|| cli_log_file.map(|s| s.to_string()))
        .or_else(|| config_log_file.map(|s| s.to_string()))
}
