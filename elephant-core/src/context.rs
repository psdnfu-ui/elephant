//! 运行时上下文：维护命名数据集的注册表。
//!
//! 支持多任务模式：每个任务完成后将其数据集发布到全局空间，
//! 后续任务可通过名称或 `task_name:dataset_name` 语法引用。
//!
//! 大文件优化：RuntimeConfig 承载临时目录、低内存模式、线程数等配置。

use polars::prelude::{DataFrame, IntoLazy, LazyFrame};
use std::collections::HashMap;
use std::sync::Arc;

use elephant_interface::config::DatasetDef;
use elephant_interface::error::PipelineError;

/// 数据集包装类型，统一 Eager 和 Lazy 模式。
#[derive(Clone)]
pub enum Dataset {
    Eager(DataFrame),
    Lazy(LazyFrame),
}

impl Dataset {
    /// 转为 LazyFrame（通过引用克隆）。
    pub fn to_lazy(&self) -> LazyFrame {
        match self {
            Dataset::Eager(df) => df.clone().lazy(),
            Dataset::Lazy(lf) => lf.clone(),
        }
    }
}

/// 简易日志记录器。
pub struct Logger {
    file: Option<std::fs::File>,
    level: String,
    format: String,  // "text" | "json"
}

impl Logger {
    pub fn new(log_file: Option<&str>, level: &str) -> Self {
        let file = log_file.and_then(|p| {
            std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(p)
                .ok()
        });
        let format = std::env::var("ELEPHANT_LOG_FORMAT").unwrap_or_else(|_| "text".into());
        Self { file, level: level.to_string(), format }
    }

    fn level_num(&self) -> u8 {
        match self.level.as_str() {
            "debug" => 0, "info" => 1, "warn" => 2, "error" => 3, _ => 1,
        }
    }

    /// debug 级别日志：仅在 log_level 为 debug 时输出。
    pub fn debug(&mut self, msg: &str) {
        if self.level_num() <= 0 { self.log("DEBUG", msg); }
    }

    /// info 级别日志。
    pub fn info(&mut self, msg: &str) {
        if self.level_num() <= 1 { self.log("INFO", msg); }
    }

    /// warn 级别日志。
    pub fn warn(&mut self, msg: &str) {
        if self.level_num() <= 2 { self.log("WARN", msg); }
    }

    /// error 级别日志：始终输出，不受日志级别限制。
    #[allow(dead_code)]
    pub fn error(&mut self, msg: &str) {
        self.log("ERROR", msg);
    }


    /// 结构化步骤追踪（JSON 或 text）。
    pub fn step(&mut self, step_id: usize, op: &str, duration_ms: u64, rows: usize, rss_mb: u64) {
        if self.format == "json" {
            let entry = format!(
                r#"{{"ts":"{}","step":{},"op":"{}","dur_ms":{},"rows":{},"rss_mb":{}}}"#,
                chrono_now(), step_id, op, duration_ms, rows, rss_mb
            );
            self.log("STEP", &entry);
        } else {
            self.info(&format!("  step {} [{}]: {}ms, {} rows", step_id, op, duration_ms, rows));
        }
    }

    fn log(&mut self, level: &str, msg: &str) {
        let ts = {
                let t = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default();
                let secs = t.as_secs();
                let h = (secs / 3600) % 24 + 8;
                let m = (secs / 60) % 60;
                let s = secs % 60;
                format!("{:02}:{:02}:{:02}", h, m, s)
            };
        let line = format!("[{ts}] [{level}] {msg}\n");
        eprint!("{line}");
        if let Some(ref mut f) = self.file {
            use std::io::Write;
            let _ = f.write_all(line.as_bytes());
        }
    }
}

/// 全局运行时配置（从 YAML execution 段解析）。
#[derive(Clone)]
#[allow(dead_code)]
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
            temp_dir: None,
            low_memory: false,
            n_threads: None,
            read_chunk_size: 50000,
            log_file: None,
            log_level: "info".into(),
            use_temp_files: false,
            shard_size_mb: None,
        }
    }
}

/// 从主 Context 提取的可克隆只读状态，用于并行子 pipeline 构建。
#[derive(Clone)]
pub struct SharedState {
    pub runtime_cfg: RuntimeConfig,
    pub task_outputs: Arc<HashMap<String, HashMap<String, Dataset>>>,
    pub dataset_defs: Arc<HashMap<String, DatasetDef>>,
    pub global_schemas: Arc<Option<HashMap<String, HashMap<String, String>>>>,
}

impl RuntimeConfig {
    pub fn from_exec_config(exec: &elephant_interface::config::ExecutionConfig) -> Self {
        Self {
            temp_dir: exec.temp_dir.clone(),
            low_memory: exec.low_memory,
            n_threads: exec.n_threads,
            read_chunk_size: exec.read_chunk_size,
            log_file: exec.log_file.clone(),
            log_level: exec.log_level.clone(),
            use_temp_files: exec.use_temp_files,
            shard_size_mb: exec.shard_size_mb,
        }
    }
}

/// 运行时上下文，存储已命名的中间数据集。
pub struct Context {
    /// 当前任务的局部数据集。
    datasets: HashMap<String, Dataset>,
    /// 上一步输出（当前任务内）。
    last_output: Option<Dataset>,
    /// 上一步输出的别名（用于临时文件模式替换数据集条目）。
    last_alias: Option<String>,
    /// 已完成任务的输出（task_name → { dataset_name → Dataset }）。
    task_outputs: Arc<HashMap<String, HashMap<String, Dataset>>>,
    /// 当前正在执行的任务名。
    current_task: Option<String>,
    /// 全局运行时配置。
    runtime_cfg: RuntimeConfig,
    /// 日志记录器。
    pub logger: Logger,
    /// 当前分片文件集合（v0.13.0）。
    current_files: Option<crate::file_set::FileSet>,
    /// 命名分片文件集合（v0.16.0：join 配对查找）。
    named_file_sets: HashMap<String, crate::file_set::FileSet>,
    pipeline_temp_root: Option<std::path::PathBuf>,
    step_counter: usize,
    /// 当前分组键值（group_apply 子 pipeline 中使用，供 write 模板替换）。
    group_keys: Option<std::collections::HashMap<String, String>>,
    /// 全局预声明数据集定义（只读，供 read 操作按名称引用）。
    dataset_defs: Arc<HashMap<String, DatasetDef>>,
    /// 全局 schema 定义（供 dataset 引用 schema: 时解析）。
    global_schemas: Arc<Option<HashMap<String, HashMap<String, String>>>>,
}

/// 简易时间戳（用于 JSON 日志）。
fn chrono_now() -> String {
    let t = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    format!("{}", t.as_secs())
}

/// 日志接口。
#[allow(dead_code)]
pub trait PipelineLogger: Send + Sync {
    fn debug(&mut self, msg: &str);
    fn info(&mut self, msg: &str);
    fn warn(&mut self, msg: &str);
    fn error(&mut self, msg: &str);
}

impl PipelineLogger for Logger {
    fn debug(&mut self, msg: &str) { Logger::debug(self, msg); }
    fn info(&mut self, msg: &str)  { Logger::info(self, msg); }
    fn warn(&mut self, msg: &str)  { Logger::warn(self, msg); }
    fn error(&mut self, msg: &str) { Logger::error(self, msg); }
}

/// 数据集存储接口。
#[allow(dead_code)]
pub trait DatasetStore: Send + Sync {
    fn get(&self, name: &str) -> Result<&Dataset, PipelineError>;
    fn set(&mut self, name: String, ds: Dataset) -> Result<(), PipelineError>;
    fn last(&self) -> Result<&Dataset, PipelineError>;
    fn last_alias(&self) -> Option<String>;
    fn resolve_input(&self, name: Option<&str>) -> Result<&Dataset, PipelineError>;
}

impl DatasetStore for Context {
    fn get(&self, name: &str) -> Result<&Dataset, PipelineError> { Context::get(self, name) }
    fn set(&mut self, name: String, ds: Dataset) -> Result<(), PipelineError> { self.store(name, ds); Ok(()) }
    fn last(&self) -> Result<&Dataset, PipelineError> { Context::last(self) }
    fn last_alias(&self) -> Option<String> { Context::last_alias(self) }
    fn resolve_input(&self, name: Option<&str>) -> Result<&Dataset, PipelineError> { Context::resolve_input(self, name) }
}


impl Context {
    pub fn new(runtime_cfg: RuntimeConfig) -> Self {
        let logger = Logger::new(
            runtime_cfg.log_file.as_deref(),
            &runtime_cfg.log_level,
        );

        Self {
            datasets: HashMap::new(),
            last_output: None,
            last_alias: None,
            task_outputs: Arc::new(HashMap::new()),
            current_task: None,
            runtime_cfg,
            logger,
            current_files: None,
            named_file_sets: HashMap::new(),
            pipeline_temp_root: None,
            step_counter: 0,
            group_keys: None,
            dataset_defs: Arc::new(HashMap::new()),
            global_schemas: Arc::new(None),
        }
    }

    /// 获取运行时配置的引用。
    pub fn runtime_config(&self) -> &RuntimeConfig {
        &self.runtime_cfg
    }

    /// 注入全局配置：预声明数据集定义和 schema 定义。
    pub fn init_config(
        &mut self,
        datasets: Option<&HashMap<String, DatasetDef>>,
        schemas: Option<&HashMap<String, HashMap<String, String>>>,
    ) {
        if let Some(d) = datasets {
            self.dataset_defs = Arc::new(d.clone());
        }
        self.global_schemas = Arc::new(schemas.cloned());
    }

    /// 按名称查找预声明数据集定义。
    pub fn get_dataset_def(&self, name: &str) -> Result<&DatasetDef, PipelineError> {
        self.dataset_defs.as_ref()
            .get(name)
            .ok_or_else(|| PipelineError::Config(format!(
                "引用的数据集 '{}' 未在 datasets 段中定义",
                name
            )))
    }

    /// 获取全局 schema 定义的引用。
    pub fn global_schemas(&self) -> &Option<HashMap<String, HashMap<String, String>>> {
        self.global_schemas.as_ref()
    }

    /// 设置当前任务名（用于日志和跨任务隔离）。
    pub fn set_current_task(&mut self, name: &str) {
        self.current_task = Some(name.to_string());
        self.datasets.clear();
        self.last_output = None;
        self.last_alias = None;
    }

    /// 将当前任务的已命名数据集发布到全局空间，供其他任务引用。
    /// 将当前任务的已命名数据集发布到全局空间。
    pub fn publish_task_outputs(&mut self) {
        if let Some(ref task_name) = self.current_task {
            let outputs = self.datasets.clone();
            Arc::make_mut(&mut self.task_outputs).insert(task_name.clone(), outputs);
        }
    }

    /// 存入一个命名数据集，同时将其设为「上一步输出」。
    pub fn store(&mut self, alias: String, ds: Dataset) {
        let ds_clone = ds.clone();
        self.last_output = Some(ds_clone);
        self.last_alias = Some(alias.clone());
        self.datasets.insert(alias, ds);
    }

    /// 获取上一步的输出。
    pub fn last(&self) -> Result<&Dataset, PipelineError> {
        self.last_output
            .as_ref()
            .ok_or_else(|| PipelineError::Operation("没有可用的上一步输出".into()))
    }

    /// 获取上一步输出的别名。
    pub fn last_alias(&self) -> Option<String> {
        self.last_alias.clone()
    }

    /// 按名称查找数据集（先查局部，再查已完成任务的输出）。
    pub fn get(&self, name: &str) -> Result<&Dataset, PipelineError> {
        if let Some(ds) = self.datasets.get(name) {
            return Ok(ds);
        }

        if let Some((task, ds_name)) = name.split_once(':') {
            if let Some(task_map) = self.task_outputs.get(task) {
                return task_map
                    .get(ds_name)
                    .ok_or_else(|| PipelineError::DatasetNotFound(format!(
                        "任务 '{}' 的输出中未找到数据集 '{}'",
                        task, ds_name
                    )));
            }
        }

        for (_task_name, task_map) in self.task_outputs.iter() {
            if let Some(ds) = task_map.get(name) {
                return Ok(ds);
            }
        }

        Err(PipelineError::DatasetNotFound(name.into()))
    }

    /// 解析输入引用：如果指定了名字就查找，否则取上一步输出。
    pub fn resolve_input(&self, input_name: Option<&str>) -> Result<&Dataset, PipelineError> {
        match input_name {
            Some(name) => self.get(name),
            None => self.last(),
        }
    }

    /// 获取当前所有已注册的数据集名称（仅当前任务）。
    pub fn list_datasets(&self) -> Vec<&str> {
        self.datasets.keys().map(|s| s.as_str()).collect()
    }

    /// 获取已发布的任务输出（用于调试）。
    // ── 分片文件集合（v0.13.0）──

    pub fn set_files(&mut self, fs: crate::file_set::FileSet) {
        self.current_files = Some(fs);
    }

    pub fn take_files(&mut self) -> Option<crate::file_set::FileSet> {
        self.current_files.take()
    }

    pub fn files(&self) -> Option<&crate::file_set::FileSet> {
        self.current_files.as_ref()
    }

    /// 存储命名的 FileSet（v0.16.0：join 配对优化）。
    pub fn store_file_set(&mut self, name: String, fs: crate::file_set::FileSet) {
        self.named_file_sets.insert(name, fs);
    }

    /// 获取命名的 FileSet。
    pub fn get_file_set(&self, name: &str) -> Option<&crate::file_set::FileSet> {
        self.named_file_sets.get(name)
    }

    /// 按 shard_key 匹配获取配对 FileSet（用于 join）。
    pub fn find_paired_file_set(&self, shard_key: &[String]) -> Option<&crate::file_set::FileSet> {
        self.named_file_sets.values().find(|fs| {
            fs.shard_key.as_deref() == Some(shard_key) && fs.len() > 0
        })
    }

    // ── 统一临时目录管理（v0.13.x）──

    pub fn set_temp_root(&mut self, root: std::path::PathBuf) {
        self.pipeline_temp_root = Some(root);
    }

    pub fn step_temp_dir(&mut self, op_name: &str) -> std::path::PathBuf {
        self.step_counter += 1;
        let base = self.pipeline_temp_root
            .as_ref()
            .cloned()
            .unwrap_or_else(std::env::temp_dir);
        let dir = base.join(format!("step_{:03}_{}", self.step_counter, op_name));
        let _ = std::fs::create_dir_all(&dir);
        dir
    }

    pub fn cleanup_temp(&self) {
        if let Some(ref root) = self.pipeline_temp_root {
            if root.exists() {
                let _ = std::fs::remove_dir_all(root);
            }
        }
    }

    pub fn list_task_outputs(&self) -> Vec<String> {
        let mut result = Vec::new();
        for (task, datasets) in self.task_outputs.iter() {
            for ds_name in datasets.keys() {
                result.push(format!("{task}:{ds_name}"));
            }
        }
        result
    }

    // ── 子 pipeline / 模板支持 ──

    /// 设置当前分组键值（group_apply 在子 pipeline 执行前调用）。
    pub fn set_group_keys(&mut self, keys: std::collections::HashMap<String, String>) {
        self.group_keys = Some(keys);
    }

    /// 解析路径模板：将 `{column_name}` 替换为分组键值。
    ///
    /// 仅在 group_apply 子 pipeline 中有效；外层 pipeline 直接返回原路径。
    pub fn resolve_path_template(&self, path: &str) -> String {
        if let Some(ref keys) = self.group_keys {
            let mut result = path.to_string();
            for (k, v) in keys {
                result = result.replace(&format!("{{{k}}}"), v);
            }
            result
        } else {
            path.to_string()
        }
    }

    /// 提取共享状态，供 group_apply 并行/串行子 pipeline 使用。
    pub fn shared_state(&self) -> SharedState {
        SharedState {
            runtime_cfg: self.runtime_cfg.clone(),
            task_outputs: Arc::clone(&self.task_outputs),
            dataset_defs: Arc::clone(&self.dataset_defs),
            global_schemas: Arc::clone(&self.global_schemas),
        }
    }

    /// 从共享状态构建独立的子 Context。
    ///
    /// 保留执行模式、运行时配置、跨任务输出；
    /// 清空局部数据集、上一步引用、临时文件。
    pub fn from_shared(state: SharedState) -> Self {
        let logger = Logger::new(
            state.runtime_cfg.log_file.as_deref(),
            &state.runtime_cfg.log_level,
        );
        Self {
            datasets: HashMap::new(),
            last_output: None,
            last_alias: None,
            task_outputs: state.task_outputs,
            current_task: None,
            runtime_cfg: state.runtime_cfg,
            logger,
            current_files: None,
            named_file_sets: HashMap::new(),
            pipeline_temp_root: None,
            step_counter: 0,
            group_keys: None,
            dataset_defs: state.dataset_defs,
            global_schemas: state.global_schemas,
        }
    }

    /// Create a lightweight child context pre-loaded with a shard DataFrame.
    pub fn fork_for_shard(&self, shard_df: DataFrame) -> Result<Self, PipelineError> {
        let logger = Logger::new(
            self.runtime_cfg.log_file.as_deref(),
            &self.runtime_cfg.log_level,
        );
        let mut child = Self {
            datasets: HashMap::new(),
            last_output: Some(Dataset::Eager(shard_df)),
            last_alias: Some("_shard".into()),
            task_outputs: Arc::clone(&self.task_outputs),
            current_task: self.current_task.clone(),
            runtime_cfg: self.runtime_cfg.clone(),
            logger,
            current_files: None,
            named_file_sets: self.named_file_sets.clone(),
            pipeline_temp_root: self.pipeline_temp_root.clone(),
            step_counter: self.step_counter,
            group_keys: self.group_keys.clone(),
            dataset_defs: Arc::clone(&self.dataset_defs),
            global_schemas: Arc::clone(&self.global_schemas),
        };
        for (name, ds) in &self.datasets {
            child.datasets.insert(name.clone(), ds.clone());
        }
        Ok(child)
    }

    /// Fork for LazyFrame shard.
    pub fn fork_for_shard_lazy(&self, shard_lf: LazyFrame) -> Result<Self, PipelineError> {
        let logger = Logger::new(
            self.runtime_cfg.log_file.as_deref(),
            &self.runtime_cfg.log_level,
        );
        let mut child = Self {
            datasets: HashMap::new(),
            last_output: Some(Dataset::Lazy(shard_lf)),
            last_alias: Some("_shard".into()),
            task_outputs: Arc::clone(&self.task_outputs),
            current_task: self.current_task.clone(),
            runtime_cfg: self.runtime_cfg.clone(),
            logger,
            current_files: None,
            named_file_sets: self.named_file_sets.clone(),
            pipeline_temp_root: self.pipeline_temp_root.clone(),
            step_counter: self.step_counter,
            group_keys: self.group_keys.clone(),
            dataset_defs: Arc::clone(&self.dataset_defs),
            global_schemas: Arc::clone(&self.global_schemas),
        };
        for (name, ds) in &self.datasets {
            child.datasets.insert(name.clone(), ds.clone());
        }
        Ok(child)
    }


}

/// 执行上下文 trait — 解耦操作与具体 Context 实现。
#[allow(dead_code)]
pub trait ExecutionContext {
    fn store(&mut self, alias: String, ds: Dataset);
    fn get(&self, name: &str) -> Result<&Dataset, PipelineError>;
    fn last(&self) -> Result<&Dataset, PipelineError>;
    fn last_alias(&self) -> Option<String>;
    fn resolve_input(&self, name: Option<&str>) -> Result<&Dataset, PipelineError>;
    fn logger(&mut self) -> &mut dyn PipelineLogger;
    fn runtime_config(&self) -> &RuntimeConfig;
    fn get_dataset_def(&self, name: &str) -> Result<&DatasetDef, PipelineError>;
    fn global_schemas(&self) -> &Option<HashMap<String, HashMap<String, String>>>;
    fn set_current_task(&mut self, name: &str);
    fn publish_task_outputs(&mut self);

    fn list_datasets(&self) -> Vec<&str>;
    fn set_group_keys(&mut self, keys: std::collections::HashMap<String, String>);
    fn shared_state(&self) -> SharedState;
    fn init_config(&mut self, datasets: Option<&std::collections::HashMap<String, elephant_interface::config::DatasetDef>>, schemas: Option<&std::collections::HashMap<String, std::collections::HashMap<String, String>>>);

    fn resolve_path_template(&self, path: &str) -> String;
    fn list_task_outputs(&self) -> Vec<String>;
}

impl ExecutionContext for Context {
    fn store(&mut self, alias: String, ds: Dataset) { Context::store(self, alias, ds); }
    fn get(&self, name: &str) -> Result<&Dataset, PipelineError> { Context::get(self, name) }
    fn last(&self) -> Result<&Dataset, PipelineError> { Context::last(self) }
    fn last_alias(&self) -> Option<String> { Context::last_alias(self) }
    fn resolve_input(&self, name: Option<&str>) -> Result<&Dataset, PipelineError> { Context::resolve_input(self, name) }
    fn logger(&mut self) -> &mut dyn PipelineLogger { &mut self.logger }
    fn runtime_config(&self) -> &RuntimeConfig { self.runtime_config() }
    fn get_dataset_def(&self, name: &str) -> Result<&DatasetDef, PipelineError> { Context::get_dataset_def(self, name) }
    fn global_schemas(&self) -> &Option<HashMap<String, HashMap<String, String>>> { Context::global_schemas(self) }
    fn set_current_task(&mut self, name: &str) { Context::set_current_task(self, name); }
    fn publish_task_outputs(&mut self) { Context::publish_task_outputs(self); }

    fn list_datasets(&self) -> Vec<&str> { Context::list_datasets(self) }
    fn set_group_keys(&mut self, keys: std::collections::HashMap<String, String>) { Context::set_group_keys(self, keys); }
    fn shared_state(&self) -> SharedState { Context::shared_state(self) }
    fn init_config(&mut self, datasets: Option<&std::collections::HashMap<String, elephant_interface::config::DatasetDef>>, schemas: Option<&std::collections::HashMap<String, std::collections::HashMap<String, String>>>) { Context::init_config(self, datasets, schemas) }

    fn resolve_path_template(&self, template: &str) -> String { Context::resolve_path_template(self, template) }
    fn list_task_outputs(&self) -> Vec<String> { Context::list_task_outputs(self) }
}
