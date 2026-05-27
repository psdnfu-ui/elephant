//! 运行时上下文：维护命名数据集的注册表。
//!
//! 支持多任务模式：每个任务完成后将其数据集发布到全局空间，
//! 后续任务可通过名称或 `task_name:dataset_name` 语法引用。
//!
//! 大文件优化：RuntimeConfig 承载临时目录、低内存模式、线程数等配置。

use polars::prelude::{DataFrame, IntoLazy, LazyFrame, ParquetWriteOptions};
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
    /// 临时文件跟踪（用于 use_temp_files 模式）。
    temp_files: Vec<std::path::PathBuf>,
    /// 临时工作目录。
    temp_workspace: Option<std::path::PathBuf>,
    /// 步骤计数器（生成唯一临时文件名）。
    step_counter: usize,
    /// 当前分片文件集合（v0.13.0）。
    current_files: Option<crate::file_set::FileSet>,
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

        // 初始化临时工作目录
        let temp_workspace = if runtime_cfg.use_temp_files {
            let base = runtime_cfg
                .temp_dir
                .as_ref()
                .map(std::path::PathBuf::from)
                .unwrap_or_else(std::env::temp_dir);
            let ws = base.join(format!("polars_pipe_{}", std::process::id()));
            if let Err(e) = std::fs::create_dir_all(&ws) {
                eprintln!("  警告: 创建临时目录失败: {e}");
                None
            } else {
                Some(ws)
            }
        } else {
            None
        };

        Self {
            datasets: HashMap::new(),
            last_output: None,
            last_alias: None,
            task_outputs: Arc::new(HashMap::new()),
            current_task: None,
            runtime_cfg,
            logger,
            temp_files: Vec::new(),
            temp_workspace,
            step_counter: 0,
            current_files: None,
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

    pub fn list_task_outputs(&self) -> Vec<String> {
        let mut result = Vec::new();
        for (task, datasets) in self.task_outputs.iter() {
            for ds_name in datasets.keys() {
                result.push(format!("{task}:{ds_name}"));
            }
        }
        result
    }

    // ── 临时文件管理 ──

    /// 是否启用了临时文件模式。
    pub fn use_temp_files(&self) -> bool {
        self.runtime_cfg.use_temp_files && self.temp_workspace.is_some()
    }

    /// 将上一步的输出物化到临时 CSV，释放内存。
    ///
    /// 成功后：
    /// - 原内存中的 DataFrame/LazyFrame 被替换为指向临时 CSV 的 LazyFrame
    /// - 临时文件路径被记录，供最终清理
    pub fn dump_last_to_temp(&mut self) -> Result<(), PipelineError> {
        if !self.use_temp_files() {
            return Ok(());
        }

        let ds = match self.last_output.take() {
            Some(ds) => ds,
            None => return Ok(()),
        };

        let ws = match self.temp_workspace.as_ref() {
            Some(p) => p,
            None => return Ok(()),
        };

        self.step_counter += 1;
        let tmp_path = ws.join(format!("step_{:03}.parquet", self.step_counter));

        // v0.12.0: Parquet 作为中间格式，统一用 sink_parquet 保证列顺序一致
        let pq_path_str = tmp_path.to_string_lossy().to_string();
        let height = match ds {
            Dataset::Eager(df) => {
                let h = df.height();
                df.lazy()
                    .with_streaming(true)
                    .sink_parquet(&pq_path_str, ParquetWriteOptions::default(), None)
                    .map_err(PipelineError::Polars)?;
                h
            }
            Dataset::Lazy(lf) => {
                lf.clone()
                    .with_streaming(true)
                    .sink_parquet(&pq_path_str, ParquetWriteOptions::default(), None)
                    .map_err(PipelineError::Polars)?;
                0
            }
        };

        eprintln!("    临时文件: {} ({} 行)", tmp_path.display(), height);

        // 记录临时文件
        self.temp_files.push(tmp_path.clone());

        // 重建：用 LazyFrame 指向临时 Parquet
        let new_lf = LazyFrame::scan_parquet(&pq_path_str, Default::default())
            .map_err(PipelineError::Polars)?;

        let new_ds = Dataset::Lazy(new_lf);
        self.last_output = Some(new_ds.clone());

        // 用该步骤的别名替换 datasets 中对应条目
        if let Some(ref alias) = self.last_alias {
            self.datasets.insert(alias.clone(), new_ds);
        }

        Ok(())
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
        let temp_workspace = if state.runtime_cfg.use_temp_files {
            let base = state
                .runtime_cfg
                .temp_dir
                .as_ref()
                .map(std::path::PathBuf::from)
                .unwrap_or_else(std::env::temp_dir);
            let ws = base.join(format!("polars_pipe_{}", std::process::id()));
            if let Err(e) = std::fs::create_dir_all(&ws) {
                eprintln!("  警告: 创建子 Context 临时目录失败: {e}");
                None
            } else {
                Some(ws)
            }
        } else {
            None
        };
        Self {
            datasets: HashMap::new(),
            last_output: None,
            last_alias: None,
            task_outputs: state.task_outputs,
            current_task: None,
            runtime_cfg: state.runtime_cfg,
            logger,
            temp_files: Vec::new(),
            temp_workspace,
            step_counter: 0,
            current_files: None,
            group_keys: None,
            dataset_defs: state.dataset_defs,
            global_schemas: state.global_schemas,
        }
    }

    /// Create a lightweight child context pre-loaded with a shard DataFrame.
    /// Used by the shard engine for parallel execution.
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
            temp_files: Vec::new(),
            temp_workspace: None,
            step_counter: self.step_counter,
            current_files: None,
            group_keys: self.group_keys.clone(),
            dataset_defs: Arc::clone(&self.dataset_defs),
            global_schemas: Arc::clone(&self.global_schemas),
        };
        // Also copy named datasets for join/cross-reference
        for (name, ds) in &self.datasets {
            child.datasets.insert(name.clone(), ds.clone());
        }
        Ok(child)
    }

    /// Fork for LazyFrame shard (streaming two-phase engine).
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
            temp_files: Vec::new(),
            temp_workspace: None,
            step_counter: self.step_counter,
            current_files: None,
            group_keys: self.group_keys.clone(),
            dataset_defs: Arc::clone(&self.dataset_defs),
            global_schemas: Arc::clone(&self.global_schemas),
        };
        for (name, ds) in &self.datasets {
            child.datasets.insert(name.clone(), ds.clone());
        }
        Ok(child)
    }

    /// 清理所有临时文件（递归删除临时工作目录）。
    pub fn cleanup_temp_files(&mut self) {
        if let Some(ref ws) = self.temp_workspace {
            let count = self.temp_files.len();
            if count > 0 {
                eprintln!("  清理 {count} 个临时文件: {}", ws.display());
            }
            let _ = std::fs::remove_dir_all(ws);
            self.temp_files.clear();
            self.temp_workspace = None;
        }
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
    fn dump_last_to_temp(&mut self) -> Result<(), PipelineError>;
    fn list_datasets(&self) -> Vec<&str>;
    fn set_group_keys(&mut self, keys: std::collections::HashMap<String, String>);
    fn shared_state(&self) -> SharedState;
    fn init_config(&mut self, datasets: Option<&std::collections::HashMap<String, elephant_interface::config::DatasetDef>>, schemas: Option<&std::collections::HashMap<String, std::collections::HashMap<String, String>>>);
    fn cleanup_temp_files(&mut self);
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
    fn dump_last_to_temp(&mut self) -> Result<(), PipelineError> { Context::dump_last_to_temp(self) }
    fn list_datasets(&self) -> Vec<&str> { Context::list_datasets(self) }
    fn set_group_keys(&mut self, keys: std::collections::HashMap<String, String>) { Context::set_group_keys(self, keys); }
    fn shared_state(&self) -> SharedState { Context::shared_state(self) }
    fn init_config(&mut self, datasets: Option<&std::collections::HashMap<String, elephant_interface::config::DatasetDef>>, schemas: Option<&std::collections::HashMap<String, std::collections::HashMap<String, String>>>) { Context::init_config(self, datasets, schemas) }
    fn cleanup_temp_files(&mut self) { Context::cleanup_temp_files(self); }
    fn resolve_path_template(&self, template: &str) -> String { Context::resolve_path_template(self, template) }
    fn list_task_outputs(&self) -> Vec<String> { Context::list_task_outputs(self) }
}
