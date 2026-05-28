//! 运行时上下文：维护命名数据集的注册表。
//!
//! v0.15.1: 拆分为内联子模块（logger / state / traits），提升可读性和可测试性。
//! 注意：因 Rust 模块解析规则，子模块内联到 context.rs 而非独立文件。

pub use self::logger::{Logger, PipelineLogger};
pub use self::state::{RuntimeConfig, SharedState};
pub use self::traits::ExecutionContext;

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;

use polars::prelude::{DataFrame, IntoLazy, LazyFrame};

use elephant_interface::config::DatasetDef;
use elephant_interface::error::PipelineError;

// ════════════════════════════════════════════════════════
//  子模块：logger — 日志记录器
// ════════════════════════════════════════════════════════

pub mod logger {
    //! 日志记录器：Logger 实现 + PipelineLogger trait。

    use std::io::Write;

    pub trait PipelineLogger: Send + Sync {
        fn debug(&mut self, msg: &str);
        fn info(&mut self, msg: &str);
        fn warn(&mut self, msg: &str);
        fn error(&mut self, msg: &str);
    }

    pub struct Logger {
        file: Option<std::fs::File>,
        level: String,
        format: String,
    }

    impl Logger {
        pub fn new(log_file: Option<&str>, level: &str) -> Self {
            let file = log_file.and_then(|p| {
                std::fs::OpenOptions::new().create(true).append(true).open(p).ok()
            });
            let format = std::env::var("ELEPHANT_LOG_FORMAT").unwrap_or_else(|_| "text".into());
            Self { file, level: level.to_string(), format }
        }

        fn level_num(&self) -> u8 {
            match self.level.as_str() {
                "debug" => 0, "info" => 1, "warn" => 2, "error" => 3, _ => 1,
            }
        }

        pub fn debug(&mut self, msg: &str) {
            if self.level_num() <= 0 { self.log("DEBUG", msg); }
        }
        pub fn info(&mut self, msg: &str) {
            if self.level_num() <= 1 { self.log("INFO", msg); }
        }
        pub fn warn(&mut self, msg: &str) {
            if self.level_num() <= 2 { self.log("WARN", msg); }
        }
        pub fn error(&mut self, msg: &str) {
            self.log("ERROR", msg);
        }

        pub fn step(&mut self, step_id: usize, op: &str, duration_ms: u64, rows: usize, rss_mb: u64) {
            if self.format == "json" {
                let entry = format!(
                    r#"{{"ts":"{}","step":{},"op":"{}","dur_ms":{},"rows":{},"rss_mb":{}}}"#,
                    super::chrono_now(), step_id, op, duration_ms, rows, rss_mb
                );
                self.log("STEP", &entry);
            } else {
                self.info(&format!("  step {} [{}]: {}ms, {} rows", step_id, op, duration_ms, rows));
            }
        }

        fn log(&mut self, level: &str, msg: &str) {
            let ts = super::chrono_now();
            let line = format!("[{ts}] [{level}] {msg}\n");
            eprint!("{line}");
            if let Some(ref mut f) = self.file {
                let _ = f.write_all(line.as_bytes());
            }
        }
    }

    impl PipelineLogger for Logger {
        fn debug(&mut self, msg: &str) { Logger::debug(self, msg); }
        fn info(&mut self, msg: &str) { Logger::info(self, msg); }
        fn warn(&mut self, msg: &str) { Logger::warn(self, msg); }
        fn error(&mut self, msg: &str) { Logger::error(self, msg); }
    }
}

// ════════════════════════════════════════════════════════
//  子模块：state — 运行时配置 + 共享状态
// ════════════════════════════════════════════════════════

pub mod state {
    //! 运行时配置 + 共享状态。

    use std::collections::HashMap;
    use std::sync::Arc;

    use elephant_interface::config::DatasetDef;

    use super::Dataset;

    #[derive(Clone)]
    pub struct RuntimeConfig {
        pub temp_dir: Option<String>,
        pub low_memory: bool,
        pub n_threads: Option<usize>,
        pub read_chunk_size: usize,
        pub log_file: Option<String>,
        pub log_level: String,
        pub use_temp_files: bool,
        pub shard_size_mb: Option<usize>,
    }

    impl Default for RuntimeConfig {
        fn default() -> Self {
            Self {
                temp_dir: None, low_memory: false, n_threads: None,
                read_chunk_size: 50000, log_file: None, log_level: "info".into(),
                use_temp_files: false, shard_size_mb: None,
            }
        }
    }

    impl RuntimeConfig {
        pub fn from_exec_config(exec: &elephant_interface::config::ExecutionConfig) -> Self {
            Self {
                temp_dir: exec.temp_dir.clone(), low_memory: exec.low_memory,
                n_threads: exec.n_threads, read_chunk_size: exec.read_chunk_size,
                log_file: exec.log_file.clone(), log_level: exec.log_level.clone(),
                use_temp_files: exec.use_temp_files, shard_size_mb: exec.shard_size_mb,
            }
        }
    }

    #[derive(Clone)]
    pub struct SharedState {
        pub runtime_cfg: RuntimeConfig,
        pub task_outputs: Arc<HashMap<String, HashMap<String, Dataset>>>,
        pub dataset_defs: Arc<HashMap<String, DatasetDef>>,
        pub global_schemas: Arc<Option<HashMap<String, HashMap<String, String>>>>,
    }
}

// ════════════════════════════════════════════════════════
//  子模块：traits — ExecutionContext trait
// ════════════════════════════════════════════════════════

    pub mod traits {
        //! 执行上下文 trait — 算子通过此 trait 与运行时交互。
        //! 所有算子依赖此 trait，而非具体 Context 类型。
        //! v0.15.1: 接入 Operation trait，所有算子统一使用此抽象。

        use std::collections::HashMap;
        use std::path::PathBuf;

        use polars::prelude::DataFrame;

        use elephant_interface::config::DatasetDef;
        use elephant_interface::error::PipelineError;

        use super::state::{RuntimeConfig, SharedState};
        use super::Dataset;

        pub trait ExecutionContext {
            // ── 数据集操作 ──
            fn store(&mut self, alias: String, ds: Dataset);
            fn get(&self, name: &str) -> Result<&Dataset, PipelineError>;
            fn last(&self) -> Result<&Dataset, PipelineError>;
            fn last_alias(&self) -> Option<String>;
            fn resolve_input(&self, name: Option<&str>) -> Result<&Dataset, PipelineError>;
            fn list_datasets(&self) -> Vec<&str>;

            // ── 日志 ──
            fn log(&mut self) -> &mut dyn super::logger::PipelineLogger;

            // ── 配置 ──
            fn runtime_config(&self) -> &RuntimeConfig;
            fn get_dataset_def(&self, name: &str) -> Result<&DatasetDef, PipelineError>;
            fn global_schemas(&self) -> &Option<HashMap<String, HashMap<String, String>>>;

            // ── 任务管理 ──
            fn set_current_task(&mut self, name: &str);
            fn publish_task_outputs(&mut self);
            fn list_task_outputs(&self) -> Vec<String>;

            // ── 分组 / 模板 ──
            fn set_group_keys(&mut self, keys: HashMap<String, String>);
            fn resolve_path_template(&self, path: &str) -> String;

            // ── 初始化 ──
            fn init_config(
                &mut self,
                datasets: Option<&HashMap<String, DatasetDef>>,
                schemas: Option<&HashMap<String, HashMap<String, String>>>,
            );

            // ── 共享状态 ──
            fn shared_state(&self) -> SharedState;

            // ── FileSet / 临时目录 (v0.15.1: 接入 trait) ──
            fn set_files(&mut self, fs: crate::file_set::FileSet);
            fn take_files(&mut self) -> Option<crate::file_set::FileSet>;
            fn store_file_set(&mut self, name: String, fs: crate::file_set::FileSet);
            fn get_file_set(&self, name: &str) -> Option<&crate::file_set::FileSet>;
            fn set_temp_root(&mut self, root: PathBuf);
            fn step_temp_dir(&mut self, op_name: &str) -> PathBuf;
            fn cleanup_temp(&self);

            // ── Fork (group_apply 子 pipeline) ──
            fn fork_for_shard(&self, shard_df: DataFrame) -> Result<Box<dyn ExecutionContext>, PipelineError>;
        }
    }

// ════════════════════════════════════════════════════════
//  主模块：Dataset + Context
// ════════════════════════════════════════════════════════

/// 数据集包装类型，统一 Eager 和 Lazy 模式。
#[derive(Clone)]
pub enum Dataset {
    Eager(DataFrame),
    Lazy(LazyFrame),
}

impl Dataset {
    pub fn to_lazy(&self) -> LazyFrame {
        match self {
            Dataset::Eager(df) => df.clone().lazy(),
            Dataset::Lazy(lf) => lf.clone(),
        }
    }
}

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

pub struct Context {
    datasets: HashMap<String, Dataset>,
    last_output: Option<Dataset>,
    last_alias: Option<String>,
    task_outputs: Arc<HashMap<String, HashMap<String, Dataset>>>,
    current_task: Option<String>,
    runtime_cfg: RuntimeConfig,
    pub logger: Logger,
    current_files: Option<crate::file_set::FileSet>,
    named_file_sets: HashMap<String, crate::file_set::FileSet>,
    pipeline_temp_root: Option<PathBuf>,
    step_counter: usize,
    group_keys: Option<HashMap<String, String>>,
    dataset_defs: Arc<HashMap<String, DatasetDef>>,
    global_schemas: Arc<Option<HashMap<String, HashMap<String, String>>>>,
}

impl Context {
    pub fn new(runtime_cfg: RuntimeConfig) -> Self {
        let logger = Logger::new(runtime_cfg.log_file.as_deref(), &runtime_cfg.log_level);
        Self {
            datasets: HashMap::new(), last_output: None, last_alias: None,
            task_outputs: Arc::new(HashMap::new()), current_task: None,
            runtime_cfg, logger, current_files: None, named_file_sets: HashMap::new(),
            pipeline_temp_root: None, step_counter: 0, group_keys: None,
            dataset_defs: Arc::new(HashMap::new()), global_schemas: Arc::new(None),
        }
    }

    pub fn runtime_config(&self) -> &RuntimeConfig { &self.runtime_cfg }

    pub fn init_config(
        &mut self, datasets: Option<&HashMap<String, DatasetDef>>,
        schemas: Option<&HashMap<String, HashMap<String, String>>>,
    ) {
        if let Some(d) = datasets { self.dataset_defs = Arc::new(d.clone()); }
        self.global_schemas = Arc::new(schemas.cloned());
    }

    pub fn get_dataset_def(&self, name: &str) -> Result<&DatasetDef, PipelineError> {
        self.dataset_defs.get(name).ok_or_else(|| {
            PipelineError::Config(format!("引用的数据集 '{}' 未在 datasets 段中定义", name))
        })
    }
    pub fn global_schemas(&self) -> &Option<HashMap<String, HashMap<String, String>>> { self.global_schemas.as_ref() }

    pub fn set_current_task(&mut self, name: &str) {
        self.current_task = Some(name.to_string());
        self.datasets.clear(); self.last_output = None; self.last_alias = None;
    }

    pub fn publish_task_outputs(&mut self) {
        if let Some(ref task_name) = self.current_task {
            Arc::make_mut(&mut self.task_outputs).insert(task_name.clone(), self.datasets.clone());
        }
    }

    pub fn list_task_outputs(&self) -> Vec<String> {
        let mut r = Vec::new();
        for (task, datasets) in self.task_outputs.iter() {
            for ds in datasets.keys() { r.push(format!("{task}:{ds}")); }
        }
        r
    }

    pub fn store(&mut self, alias: String, ds: Dataset) {
        self.last_output = Some(ds.clone());
        self.last_alias = Some(alias.clone());
        self.datasets.insert(alias, ds);
    }

    pub fn last(&self) -> Result<&Dataset, PipelineError> {
        self.last_output.as_ref()
            .ok_or_else(|| PipelineError::Operation("没有可用的上一步输出".into()))
    }
    pub fn last_alias(&self) -> Option<String> { self.last_alias.clone() }

    pub fn get(&self, name: &str) -> Result<&Dataset, PipelineError> {
        if let Some(ds) = self.datasets.get(name) { return Ok(ds); }
        if let Some((task, ds_name)) = name.split_once(':') {
            if let Some(m) = self.task_outputs.get(task) {
                return m.get(ds_name).ok_or_else(||
                    PipelineError::DatasetNotFound(format!("任务 '{task}' 中无数据集 '{ds_name}'"))
                );
            }
        }
        for (_, m) in self.task_outputs.iter() {
            if let Some(ds) = m.get(name) { return Ok(ds); }
        }
        Err(PipelineError::DatasetNotFound(name.into()))
    }

    pub fn resolve_input(&self, name: Option<&str>) -> Result<&Dataset, PipelineError> {
        match name { Some(n) => self.get(n), None => self.last() }
    }
    pub fn list_datasets(&self) -> Vec<&str> { self.datasets.keys().map(|s| s.as_str()).collect() }

    pub fn set_files(&mut self, fs: crate::file_set::FileSet) { self.current_files = Some(fs); }
    pub fn take_files(&mut self) -> Option<crate::file_set::FileSet> { self.current_files.take() }
    pub fn files(&self) -> Option<&crate::file_set::FileSet> { self.current_files.as_ref() }

    pub fn store_file_set(&mut self, name: String, fs: crate::file_set::FileSet) { self.named_file_sets.insert(name, fs); }
    pub fn get_file_set(&self, name: &str) -> Option<&crate::file_set::FileSet> { self.named_file_sets.get(name) }
    pub fn find_paired_file_set(&self, shard_key: &[String]) -> Option<&crate::file_set::FileSet> {
        self.named_file_sets.values().find(|fs| fs.shard_key.as_deref() == Some(shard_key) && fs.len() > 0)
    }

    pub fn set_temp_root(&mut self, root: PathBuf) { self.pipeline_temp_root = Some(root); }
    pub fn step_temp_dir(&mut self, op_name: &str) -> PathBuf {
        self.step_counter += 1;
        let base = self.pipeline_temp_root.clone().unwrap_or_else(std::env::temp_dir);
        let dir = base.join(format!("step_{:03}_{}", self.step_counter, op_name));
        let _ = std::fs::create_dir_all(&dir);
        dir
    }
    pub fn cleanup_temp(&self) {
        if let Some(ref root) = self.pipeline_temp_root {
            if root.exists() { let _ = std::fs::remove_dir_all(root); }
        }
    }

    pub fn set_group_keys(&mut self, keys: HashMap<String, String>) { self.group_keys = Some(keys); }
    pub fn resolve_path_template(&self, path: &str) -> String {
        if let Some(ref keys) = self.group_keys {
            let mut r = path.to_string();
            for (k, v) in keys { r = r.replace(&format!("{{{k}}}"), v); }
            r
        } else { path.to_string() }
    }

    pub fn shared_state(&self) -> SharedState {
        SharedState {
            runtime_cfg: self.runtime_cfg.clone(), task_outputs: Arc::clone(&self.task_outputs),
            dataset_defs: Arc::clone(&self.dataset_defs), global_schemas: Arc::clone(&self.global_schemas),
        }
    }
    pub fn from_shared(state: SharedState) -> Self {
        let logger = Logger::new(state.runtime_cfg.log_file.as_deref(), &state.runtime_cfg.log_level);
        Self {
            datasets: HashMap::new(), last_output: None, last_alias: None,
            task_outputs: state.task_outputs, current_task: None, runtime_cfg: state.runtime_cfg,
            logger, current_files: None, named_file_sets: HashMap::new(),
            pipeline_temp_root: None, step_counter: 0, group_keys: None,
            dataset_defs: state.dataset_defs, global_schemas: state.global_schemas,
        }
    }

    pub fn fork_for_shard(&self, shard_df: DataFrame) -> Result<Self, PipelineError> { self.fork_inner(Some(shard_df), None) }
    pub fn fork_for_shard_lazy(&self, shard_lf: LazyFrame) -> Result<Self, PipelineError> { self.fork_inner(None, Some(shard_lf)) }

    fn fork_inner(&self, eager: Option<DataFrame>, lazy: Option<LazyFrame>) -> Result<Self, PipelineError> {
        let logger = Logger::new(self.runtime_cfg.log_file.as_deref(), &self.runtime_cfg.log_level);
        let (lo, la) = if let Some(df) = eager {
            (Some(Dataset::Eager(df)), Some("_shard".into()))
        } else if let Some(lf) = lazy {
            (Some(Dataset::Lazy(lf)), Some("_shard".into()))
        } else { (None, None) };
        let mut child = Self {
            datasets: HashMap::new(), last_output: lo, last_alias: la,
            task_outputs: Arc::clone(&self.task_outputs), current_task: self.current_task.clone(),
            runtime_cfg: self.runtime_cfg.clone(), logger,
            current_files: None, named_file_sets: self.named_file_sets.clone(),
            pipeline_temp_root: self.pipeline_temp_root.clone(), step_counter: self.step_counter,
            group_keys: self.group_keys.clone(),
            dataset_defs: Arc::clone(&self.dataset_defs), global_schemas: Arc::clone(&self.global_schemas),
        };
        for (n, d) in &self.datasets { child.datasets.insert(n.clone(), d.clone()); }
        Ok(child)
    }
}

impl traits::ExecutionContext for Context {
    fn store(&mut self, a: String, d: Dataset) { Context::store(self, a, d); }
    fn get(&self, n: &str) -> Result<&Dataset, PipelineError> { Context::get(self, n) }
    fn last(&self) -> Result<&Dataset, PipelineError> { Context::last(self) }
    fn last_alias(&self) -> Option<String> { Context::last_alias(self) }
    fn resolve_input(&self, n: Option<&str>) -> Result<&Dataset, PipelineError> { Context::resolve_input(self, n) }
    fn list_datasets(&self) -> Vec<&str> { Context::list_datasets(self) }
    fn log(&mut self) -> &mut dyn PipelineLogger { &mut self.logger }
    fn runtime_config(&self) -> &RuntimeConfig { self.runtime_config() }
    fn get_dataset_def(&self, n: &str) -> Result<&DatasetDef, PipelineError> { Context::get_dataset_def(self, n) }
    fn global_schemas(&self) -> &Option<HashMap<String, HashMap<String, String>>> { Context::global_schemas(self) }
    fn set_current_task(&mut self, n: &str) { Context::set_current_task(self, n); }
    fn publish_task_outputs(&mut self) { Context::publish_task_outputs(self); }
    fn list_task_outputs(&self) -> Vec<String> { Context::list_task_outputs(self) }
    fn set_group_keys(&mut self, k: HashMap<String, String>) { Context::set_group_keys(self, k); }
    fn resolve_path_template(&self, p: &str) -> String { Context::resolve_path_template(self, p) }
    fn init_config(&mut self, d: Option<&HashMap<String, DatasetDef>>, s: Option<&HashMap<String, HashMap<String, String>>>) { Context::init_config(self, d, s); }
    fn shared_state(&self) -> SharedState { Context::shared_state(self) }
    fn set_files(&mut self, fs: crate::file_set::FileSet) { Context::set_files(self, fs); }
    fn take_files(&mut self) -> Option<crate::file_set::FileSet> { Context::take_files(self) }
    fn store_file_set(&mut self, n: String, fs: crate::file_set::FileSet) { Context::store_file_set(self, n, fs); }
    fn get_file_set(&self, n: &str) -> Option<&crate::file_set::FileSet> { Context::get_file_set(self, n) }
    fn set_temp_root(&mut self, r: PathBuf) { Context::set_temp_root(self, r); }
    fn step_temp_dir(&mut self, op: &str) -> PathBuf { Context::step_temp_dir(self, op) }
    fn cleanup_temp(&self) { Context::cleanup_temp(self); }
    fn fork_for_shard(&self, df: DataFrame) -> Result<Box<dyn ExecutionContext>, PipelineError> {
        Context::fork_for_shard(self, df).map(|c| Box::new(c) as Box<dyn ExecutionContext>)
    }
}
