//! elephant-logger — PipelineLogger 实现。
//!
//! 提供 Logger 结构体和 PipelineLogger trait。

use std::io::Write;
use std::sync::Arc;

/// 外部日志接收器（TUI 等）：有 sink 时不写 stderr。
pub trait LogSink: Send + Sync {
    fn emit(&self, level: &str, msg: &str);
    fn progress(&self, _stage: &str) {}
}

/// 日志记录器 trait — 所有日志实现需满足此接口。
pub trait PipelineLogger: Send + Sync {
    fn debug(&mut self, msg: &str);
    fn info(&mut self, msg: &str);
    fn warn(&mut self, msg: &str);
    fn error(&mut self, msg: &str);
    fn progress(&mut self, stage: &str) {
        let _ = stage;
    }
    fn step(&mut self, step_id: usize, op: &str, duration_ms: u64, rows: usize, rss_mb: u64) {
        self.info(&format!("  step {step_id} [{op}]: {duration_ms}ms, {rows} rows"));
        let _ = rss_mb;
    }
}

/// 日志记录器。
pub struct Logger {
    file: Option<std::fs::File>,
    level: String,
    format: String,
    sink: Option<Arc<dyn LogSink>>,
}

impl Logger {
    pub fn new(log_file: Option<&str>, level: &str) -> Self {
        Self::with_sink(log_file, level, None)
    }

    pub fn with_sink(
        log_file: Option<&str>,
        level: &str,
        sink: Option<Arc<dyn LogSink>>,
    ) -> Self {
        let file = log_file.and_then(|p| {
            std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(p)
                .ok()
        });
        let format = std::env::var("ELEPHANT_LOG_FORMAT").unwrap_or_else(|_| "text".into());
        Self {
            file,
            level: level.to_string(),
            format,
            sink,
        }
    }

    fn level_num(&self) -> u8 {
        match self.level.as_str() {
            "debug" => 0,
            "info" => 1,
            "warn" => 2,
            "error" => 3,
            _ => 1,
        }
    }

    pub fn debug(&mut self, msg: &str) {
        if self.level_num() == 0 {
            self.log("DEBUG", msg);
        }
    }
    pub fn info(&mut self, msg: &str) {
        if self.level_num() <= 1 {
            self.log("INFO", msg);
        }
    }
    pub fn warn(&mut self, msg: &str) {
        if self.level_num() <= 2 {
            self.log("WARN", msg);
        }
    }
    pub fn error(&mut self, msg: &str) {
        self.log("ERROR", msg);
    }

    pub fn progress(&mut self, stage: &str) {
        if let Some(ref sink) = self.sink {
            sink.progress(stage);
        }
    }

    pub fn step(&mut self, step_id: usize, op: &str, duration_ms: u64, rows: usize, rss_mb: u64) {
        if self.format == "json" {
            let entry = format!(
                r#"{{"ts":"{}","step":{},"op":"{}","dur_ms":{},"rows":{},"rss_mb":{}}}"#,
                chrono_now(),
                step_id,
                op,
                duration_ms,
                rows,
                rss_mb
            );
            self.log("STEP", &entry);
        } else {
            self.info(&format!(
                "  step {} [{}]: {}ms, {} rows",
                step_id, op, duration_ms, rows
            ));
        }
    }

    fn log(&mut self, level: &str, msg: &str) {
        let ts = chrono_now();
        let line = format!("[{ts}] [{level}] {msg}");
        if let Some(ref sink) = self.sink {
            sink.emit(level, &line);
        } else {
            eprintln!("{line}");
        }
        if let Some(ref mut f) = self.file {
            let _ = f.write_all(format!("{line}\n").as_bytes());
        }
    }
}

impl PipelineLogger for Logger {
    fn debug(&mut self, msg: &str) {
        Logger::debug(self, msg);
    }
    fn info(&mut self, msg: &str) {
        Logger::info(self, msg);
    }
    fn warn(&mut self, msg: &str) {
        Logger::warn(self, msg);
    }
    fn error(&mut self, msg: &str) {
        Logger::error(self, msg);
    }
    fn progress(&mut self, stage: &str) {
        Logger::progress(self, stage);
    }
    fn step(&mut self, step_id: usize, op: &str, duration_ms: u64, rows: usize, rss_mb: u64) {
        Logger::step(self, step_id, op, duration_ms, rows, rss_mb);
    }
}

/// 返回 UTC+8 格式化的时间字符串（HH:MM:SS）。
pub fn chrono_now() -> String {
    let t = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    let secs = t.as_secs();
    let h = (secs / 3600) % 24 + 8;
    let m = (secs / 60) % 60;
    let s = secs % 60;
    format!("{:02}:{:02}:{:02}", h, m, s)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    struct TestSink {
        lines: Mutex<Vec<String>>,
    }

    impl LogSink for TestSink {
        fn emit(&self, level: &str, msg: &str) {
            self.lines
                .lock()
                .unwrap()
                .push(format!("[{level}] {msg}"));
        }
    }

    #[test]
    fn logger_with_sink_skips_stderr() {
        let sink = Arc::new(TestSink {
            lines: Mutex::new(Vec::new()),
        });
        let mut logger = Logger::with_sink(None, "info", Some(sink.clone()));
        logger.info("hello tui");
        let lines = sink.lines.lock().unwrap();
        assert_eq!(lines.len(), 1);
        assert!(lines[0].contains("hello tui"));
    }
}
