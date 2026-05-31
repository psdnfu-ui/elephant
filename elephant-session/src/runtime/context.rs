//! 运行时上下文（Arrow 版本）：维护命名数据集的注册表。
//!
//! 使用 Arrow RecordBatch 替代 Polars DataFrame。

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use arrow::record_batch::RecordBatch;

use elephant_common::error::PipelineError;
use elephant_common::FileSet;
use crate::logging::PipelineLogger;
use elephant_common::config::{DatasetDef, Step};
use elephant_common::{PipelineHints, WriteMergeMode};
use crate::logging::Logger;
use elephant_storage::IoRegistry;
use elephant_storage::EnvConfig;

use crate::cache::StageCache;
use crate::session::ElephantSession;

// ════════════════════════════════════════════════════════
//  RuntimeConfig
// ════════════════════════════════════════════════════════

#[derive(Clone)]
pub struct RuntimeConfig {
    pub n_threads: Option<usize>,
    pub read_threads: Option<usize>,
    pub write_threads: Option<usize>,
    pub read_chunk_size: usize,
    pub log_file: Option<String>,
    pub log_level: String,
    pub shard_size_mb: Option<usize>,
    pub resume: bool,
    /// 工作区根目录，默认 `./.workspace/`。
    pub workspace: String,
    pub window_coefficient: f64,
    /// SQL SELECT 阶段缓存（默认开启）。
    pub cache_enabled: bool,
    /// 外部日志 sink（TUI）；有值时不写 stderr。
    pub log_sink: Option<Arc<dyn crate::logging::LogSink>>,
}

impl Default for RuntimeConfig {
    fn default() -> Self {
        Self {
            n_threads: None,
            read_threads: None,
            write_threads: None,
            read_chunk_size: 50000, log_file: None, log_level: "info".into(),
            shard_size_mb: None, resume: false,
            workspace: "./.workspace".into(),
            window_coefficient: 4.0,
            cache_enabled: true,
            log_sink: None,
        }
    }
}

impl RuntimeConfig {
    pub fn from_exec_config(exec: &elephant_common::config::ExecutionConfig) -> Self {
        Self {
            n_threads: exec.n_threads.or(Some(4)),
            read_threads: exec.read_threads,
            write_threads: exec.write_threads,
            read_chunk_size: exec.read_chunk_size,
            log_file: exec.log_file.clone(), log_level: exec.log_level.clone(),
            shard_size_mb: exec.shard_size_mb.or(Some(16)), resume: exec.resume,
            workspace: exec.workspace.clone().unwrap_or_else(|| "./.workspace".into()),
            window_coefficient: exec.window_coefficient,
            cache_enabled: true,
            log_sink: None,
        }
    }

    /// read/collect/transform 等 IO 算子：读取线程数，step > execution > n_threads > 默认 1。
    pub fn resolve_read_threads(&self, step: &Step) -> usize {
        step.read_threads
            .or(self.read_threads)
            .or(self.n_threads)
            .unwrap_or(1)
            .max(1)
    }

    /// read/collect/transform 等 IO 算子：写入线程数，step > execution > n_threads-1 > 默认 3。
    pub fn resolve_write_threads(&self, step: &Step) -> usize {
        step.write_threads
            .or(self.write_threads)
            .or(self.n_threads.map(|n| (n.saturating_sub(1)).max(1)))
            .unwrap_or(3)
            .max(1)
    }

    /// 从工作区 env.toml 覆盖运行时字段。
    pub fn apply_env_config(&mut self, env: &EnvConfig) {
        if let Some(v) = env.shard_size_mb {
            self.shard_size_mb = Some(v);
        }
        if let Some(v) = env.read_threads {
            self.read_threads = Some(v);
        }
        if let Some(v) = env.write_threads {
            self.write_threads = Some(v);
        }
        if let Some(v) = env.n_threads {
            self.n_threads = Some(v);
        }
        if let Some(ref v) = env.log_level {
            self.log_level = v.clone();
        }
        if let Some(v) = env.read_chunk_size {
            self.read_chunk_size = v;
        }
        if let Some(v) = env.window_coefficient {
            self.window_coefficient = v;
        }
        if let Some(v) = env.cache_enabled {
            self.cache_enabled = v;
        }
    }

    /// 将当前运行时配置写回 env.toml 结构。
    pub fn to_env_config(&self) -> EnvConfig {
        EnvConfig {
            shard_size_mb: self.shard_size_mb,
            read_threads: self.read_threads,
            write_threads: self.write_threads,
            n_threads: self.n_threads,
            log_level: Some(self.log_level.clone()),
            read_chunk_size: Some(self.read_chunk_size),
            window_coefficient: Some(self.window_coefficient),
            cache_enabled: Some(self.cache_enabled),
        }
    }

    /// 应用单条 conf key（支持 env 别名）。
    pub fn apply_conf_key(&mut self, key: &str, value: &str) -> Result<(), String> {
        let mut patch = EnvConfig::default();
        patch.apply_key(key, value)?;
        self.apply_env_config(&patch);
        Ok(())
    }
}

// ════════════════════════════════════════════════════════
//  SharedState
// ════════════════════════════════════════════════════════

#[derive(Clone)]
pub struct SharedState {
    pub runtime_cfg: RuntimeConfig,
    pub task_outputs: Arc<HashMap<String, HashMap<String, Dataset>>>,
    pub dataset_defs: Arc<HashMap<String, DatasetDef>>,
    pub global_schemas: Arc<Option<HashMap<String, HashMap<String, String>>>>,
}

// ════════════════════════════════════════════════════════
//  Dataset — 统一包装 RecordBatch 列表
// ════════════════════════════════════════════════════════

#[derive(Clone)]
pub enum Dataset {
    Batches(Vec<RecordBatch>),
}

impl Dataset {
    pub fn batches(&self) -> &[RecordBatch] {
        match self { Dataset::Batches(b) => b }
    }
    pub fn row_count(&self) -> usize {
        match self { Dataset::Batches(b) => b.iter().map(|b| b.num_rows()).sum() }
    }
    pub fn is_empty(&self) -> bool { self.row_count() == 0 }
    pub fn schema_columns(&self) -> Vec<String> {
        match self {
            Dataset::Batches(b) => {
                b.first()
                    .map(|rb| rb.schema().fields().iter().map(|f| f.name().clone()).collect())
                    .unwrap_or_default()
            }
        }
    }
    pub fn empty() -> Self {
        Dataset::Batches(vec![RecordBatch::new_empty(Arc::new(arrow::datatypes::Schema::empty()))])
    }
}

// ════════════════════════════════════════════════════════
//  ExecutionContext trait
// ════════════════════════════════════════════════════════

pub trait ExecutionContext {
    fn store(&mut self, alias: String, ds: Dataset);
    fn get(&self, name: &str) -> Result<&Dataset, PipelineError>;
    fn last(&self) -> Result<&Dataset, PipelineError>;
    fn last_alias(&self) -> Option<String>;
    fn resolve_input(&self, name: Option<&str>) -> Result<&Dataset, PipelineError>;
    fn list_datasets(&self) -> Vec<&str>;
    fn logger(&mut self) -> &mut dyn PipelineLogger;
    fn runtime_config(&self) -> &RuntimeConfig;
    fn get_dataset_def(&self, name: &str) -> Result<&DatasetDef, PipelineError>;
    fn global_schemas(&self) -> &Option<HashMap<String, HashMap<String, String>>>;
    fn set_current_task(&mut self, name: &str);
    fn publish_task_outputs(&mut self);
    fn list_task_outputs(&self) -> Vec<String>;
    fn set_group_keys(&mut self, keys: HashMap<String, String>);
    fn resolve_path_template(&self, path: &str) -> String;
    fn init_config(&mut self, datasets: Option<&HashMap<String, DatasetDef>>, schemas: Option<&HashMap<String, HashMap<String, String>>>);
    fn shared_state(&self) -> SharedState;
    fn set_files(&mut self, fs: FileSet);
    fn take_files(&mut self) -> Option<FileSet>;
    fn store_file_set(&mut self, name: String, fs: FileSet);
    fn get_file_set(&self, name: &str) -> Option<&FileSet>;
    fn find_paired_file_set(&self, shard_key: &[String]) -> Option<&FileSet>;
    fn set_temp_root(&mut self, root: PathBuf);
    fn step_temp_dir(&mut self, op_name: &str) -> PathBuf;
    fn step_temp_dir_root(&self) -> PathBuf;
    fn cleanup_temp(&self);
    fn allocate_read_staging_dir(&mut self) -> PathBuf;
    fn read_staging_dirs(&self) -> &[PathBuf];
    fn cleanup_read_staging(&mut self, except_paths: &[PathBuf]);
    fn io_registry(&self) -> &elephant_storage::IoRegistry;
    fn set_pipeline_hints(&mut self, hints: PipelineHints);
    fn pipeline_hints(&self) -> &PipelineHints;
    fn write_merge_mode(&self, input_alias: &str) -> WriteMergeMode;
    fn group_by_defer_merge(&self, alias: &str) -> bool;
    fn is_warning_acked(&self, code: &str) -> bool;

    /// SQL 物化：优先使用阶段缓存目录，否则回退 step_temp_dir。
    fn resolve_work_dir(&mut self, op_name: &str) -> PathBuf {
        self.step_temp_dir(op_name)
    }
    fn set_stage_work_dir(&mut self, _dir: Option<PathBuf>) {}
    fn set_final_stage_dir(&mut self, _dir: Option<PathBuf>) {}
    fn sql_materialize(&self) -> bool {
        false
    }
    fn sql_cache_enabled(&self) -> bool {
        false
    }
    fn stage_cache(&self) -> Option<&StageCache> {
        None
    }
    fn set_sql_materialize(&mut self, _enabled: bool) {}
    fn source_key(&self) -> Option<&str> {
        None
    }
    fn set_source_key(&mut self, _key: String) {}
    fn parent_stage_key(&self) -> Option<&str> {
        None
    }
    fn set_parent_stage_key(&mut self, _key: String) {}
    fn output_shard_prefix(&self) -> Option<&str> {
        None
    }
    fn set_output_shard_prefix(&mut self, _prefix: Option<String>) {}
    fn session(&self) -> Option<&ElephantSession> {
        None
    }
    fn session_arc(&self) -> Option<Arc<ElephantSession>> {
        None
    }
}

// ════════════════════════════════════════════════════════
//  Context
// ════════════════════════════════════════════════════════

pub struct Context {
    datasets: HashMap<String, Dataset>,
    last_output: Option<Dataset>,
    last_alias: Option<String>,
    task_outputs: Arc<HashMap<String, HashMap<String, Dataset>>>,
    current_task: Option<String>,
    runtime_cfg: RuntimeConfig,
    logger: Logger,
    current_files: Option<FileSet>,
    named_file_sets: HashMap<String, FileSet>,
    workspace_root: Option<PathBuf>,
    step_counter: usize,
    group_keys: Option<HashMap<String, String>>,
    dataset_defs: Arc<HashMap<String, DatasetDef>>,
    global_schemas: Arc<Option<HashMap<String, HashMap<String, String>>>>,
    io_registry: IoRegistry,
    pipeline_hints: PipelineHints,
    read_staging_dirs: Vec<PathBuf>,
    preview_capture_enabled: bool,
    preview_batches: Arc<Mutex<Vec<RecordBatch>>>,
    stage_cache: StageCache,
    sql_materialize: bool,
    stage_work_dir: Option<PathBuf>,
    final_stage_dir: Option<PathBuf>,
    output_shard_prefix: Option<String>,
    source_key: Option<String>,
    parent_stage_key: Option<String>,
    session: Option<Arc<ElephantSession>>,
}

impl Context {
    pub fn new(runtime_cfg: RuntimeConfig) -> Self {
        let logger = Logger::with_sink(
            runtime_cfg.log_file.as_deref(),
            &runtime_cfg.log_level,
            runtime_cfg.log_sink.clone(),
        );
        let workspace = PathBuf::from(&runtime_cfg.workspace);
        let stage_cache = StageCache::new(workspace.clone());
        Self {
            datasets: HashMap::new(), last_output: None, last_alias: None,
            task_outputs: Arc::new(HashMap::new()), current_task: None,
            runtime_cfg, logger, current_files: None, named_file_sets: HashMap::new(),
            workspace_root: Some(workspace), step_counter: 0, group_keys: None,
            dataset_defs: Arc::new(HashMap::new()), global_schemas: Arc::new(None),
            io_registry: elephant_storage::default_io_registry(),
            pipeline_hints: PipelineHints::default(),
            read_staging_dirs: Vec::new(),
            preview_capture_enabled: false,
            preview_batches: Arc::new(Mutex::new(Vec::new())),
            stage_cache,
            sql_materialize: false,
            stage_work_dir: None,
            final_stage_dir: None,
            output_shard_prefix: None,
            source_key: None,
            parent_stage_key: None,
            session: None,
        }
    }

    pub fn set_session(&mut self, session: Arc<ElephantSession>) {
        self.session = Some(session);
    }

    pub fn session(&self) -> Option<&ElephantSession> {
        self.session.as_deref()
    }

    pub fn session_arc(&self) -> Option<Arc<ElephantSession>> {
        self.session.clone()
    }

    pub fn set_preview_capture(&mut self, enabled: bool) {
        self.preview_capture_enabled = enabled;
        self.preview_batches.lock().unwrap().clear();
    }

    pub fn preview_capture_enabled(&self) -> bool {
        self.preview_capture_enabled
    }

    pub fn preview_batches_arc(&self) -> Arc<Mutex<Vec<RecordBatch>>> {
        Arc::clone(&self.preview_batches)
    }

    pub fn take_preview_batches(&mut self) -> Option<Vec<RecordBatch>> {
        let batches = std::mem::take(&mut *self.preview_batches.lock().unwrap());
        if batches.is_empty() {
            None
        } else {
            Some(batches)
        }
    }

    pub fn set_pipeline_hints(&mut self, hints: PipelineHints) {
        self.pipeline_hints = hints;
    }

    pub fn pipeline_hints(&self) -> &PipelineHints {
        &self.pipeline_hints
    }

    pub fn runtime_config(&self) -> &RuntimeConfig { &self.runtime_cfg }

    pub fn init_config(&mut self, datasets: Option<&HashMap<String, DatasetDef>>, schemas: Option<&HashMap<String, HashMap<String, String>>>) {
        if let Some(d) = datasets { self.dataset_defs = Arc::new(d.clone()); }
        self.global_schemas = Arc::new(schemas.cloned());
    }

    pub fn get_dataset_def(&self, name: &str) -> Result<&DatasetDef, PipelineError> {
        self.dataset_defs.get(name).ok_or_else(|| PipelineError::Config(format!("数据集 '{}' 未定义", name)))
    }
    pub fn global_schemas(&self) -> &Option<HashMap<String, HashMap<String, String>>> { &self.global_schemas }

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
        self.last_output.as_ref().ok_or_else(|| PipelineError::Operation("没有可用的上一步输出".into()))
    }
    pub fn last_alias(&self) -> Option<String> { self.last_alias.clone() }

    pub fn get(&self, name: &str) -> Result<&Dataset, PipelineError> {
        if let Some(ds) = self.datasets.get(name) { return Ok(ds); }
        if let Some((task, ds_name)) = name.split_once(':')
            && let Some(m) = self.task_outputs.get(task) {
                return m.get(ds_name).ok_or_else(|| PipelineError::DatasetNotFound(format!("任务 '{task}' 中无数据集 '{ds_name}'")));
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

    pub fn set_files(&mut self, fs: FileSet) { self.current_files = Some(fs); }
    pub fn take_files(&mut self) -> Option<FileSet> { self.current_files.take() }
    pub fn files(&self) -> Option<&FileSet> { self.current_files.as_ref() }
    pub fn store_file_set(&mut self, name: String, fs: FileSet) { self.named_file_sets.insert(name, fs); }
    pub fn get_file_set(&self, name: &str) -> Option<&FileSet> { self.named_file_sets.get(name) }
    pub fn find_paired_file_set(&self, shard_key: &[String]) -> Option<&FileSet> {
        self.named_file_sets.values().find(|fs| fs.shard_key.as_deref() == Some(shard_key) && !fs.is_empty())
    }

    pub fn set_temp_root(&mut self, root: PathBuf) { self.workspace_root = Some(root); }
    pub fn step_temp_dir_root(&self) -> PathBuf {
        self.workspace_root.clone().unwrap_or_else(|| PathBuf::from("./.workspace"))
    }
    pub fn step_temp_dir(&mut self, op_name: &str) -> PathBuf {
        self.step_counter += 1;
        let base = self.workspace_root.clone().unwrap_or_else(|| PathBuf::from("./.workspace"));
        let dir = base.join(format!("step_{:03}_{}", self.step_counter, op_name));
        let _ = std::fs::create_dir_all(&dir);
        dir
    }
    pub fn cleanup_temp(&self) {
        if let Some(ref root) = self.workspace_root && root.exists() { let _ = std::fs::remove_dir_all(root); }
    }

    pub fn allocate_read_staging_dir(&mut self) -> PathBuf {
        let base = self.step_temp_dir_root();
        let dir = base.join("read").join(uuid::Uuid::new_v4().to_string());
        let _ = std::fs::create_dir_all(&dir);
        self.read_staging_dirs.push(dir.clone());
        dir
    }

    pub fn read_staging_dirs(&self) -> &[PathBuf] {
        &self.read_staging_dirs
    }

    pub fn cleanup_read_staging(&mut self, except_paths: &[PathBuf]) {
        let to_remove: Vec<PathBuf> = self
            .read_staging_dirs
            .iter()
            .filter(|staging| {
                !except_paths
                    .iter()
                    .any(|p| p.starts_with(staging.as_path()))
            })
            .cloned()
            .collect();
        for dir in &to_remove {
            let read_root = dir.parent().filter(|p| p.file_name().is_some_and(|n| n == "read"));
            let _ = std::fs::remove_dir_all(dir);
            if let Some(root) = read_root {
                let _ = std::fs::remove_dir(root);
            }
        }
        self.read_staging_dirs
            .retain(|d| !to_remove.iter().any(|r| r == d));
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
        let logger = Logger::with_sink(
            state.runtime_cfg.log_file.as_deref(),
            &state.runtime_cfg.log_level,
            state.runtime_cfg.log_sink.clone(),
        );
        let workspace = PathBuf::from(&state.runtime_cfg.workspace);
        let stage_cache = StageCache::new(&workspace);
        Self {
            datasets: HashMap::new(), last_output: None, last_alias: None,
            task_outputs: state.task_outputs, current_task: None, runtime_cfg: state.runtime_cfg,
            logger, current_files: None, named_file_sets: HashMap::new(),
            workspace_root: Some(workspace), step_counter: 0, group_keys: None,
            dataset_defs: state.dataset_defs, global_schemas: state.global_schemas,
            io_registry: elephant_storage::default_io_registry(),
            pipeline_hints: PipelineHints::default(),
            read_staging_dirs: Vec::new(),
            preview_capture_enabled: false,
            preview_batches: Arc::new(Mutex::new(Vec::new())),
            stage_cache,
            sql_materialize: false,
            stage_work_dir: None,
            final_stage_dir: None,
            output_shard_prefix: None,
            source_key: None,
            parent_stage_key: None,
            session: None,
        }
    }

    pub fn set_sql_materialize(&mut self, enabled: bool) {
        self.sql_materialize = enabled;
    }

    pub fn sql_materialize(&self) -> bool {
        self.sql_materialize
    }

    pub fn resolve_work_dir(&mut self, op_name: &str) -> PathBuf {
        if self.sql_materialize {
            if let Some(ref dir) = self.stage_work_dir {
                let _ = std::fs::create_dir_all(dir);
                return dir.clone();
            }
            if let Some(ref dir) = self.final_stage_dir {
                let staging = dir.join(format!("_staging_{op_name}"));
                let _ = std::fs::create_dir_all(&staging);
                return staging;
            }
        }
        self.step_temp_dir(op_name)
    }

    pub fn set_stage_work_dir(&mut self, dir: Option<PathBuf>) {
        self.stage_work_dir = dir;
    }

    pub fn set_final_stage_dir(&mut self, dir: Option<PathBuf>) {
        self.final_stage_dir = dir;
    }

    pub fn sql_cache_enabled(&self) -> bool {
        self.sql_materialize && self.runtime_cfg.cache_enabled
    }

    pub fn stage_cache(&self) -> &StageCache {
        &self.stage_cache
    }

    pub fn set_source_key(&mut self, key: String) {
        self.source_key = Some(key);
    }

    pub fn source_key(&self) -> Option<&str> {
        self.source_key.as_deref()
    }

    pub fn set_parent_stage_key(&mut self, key: String) {
        self.parent_stage_key = Some(key);
    }

    pub fn parent_stage_key(&self) -> Option<&str> {
        self.parent_stage_key.as_deref()
    }

    pub fn set_output_shard_prefix(&mut self, prefix: Option<String>) {
        self.output_shard_prefix = prefix;
    }

    pub fn output_shard_prefix(&self) -> Option<&str> {
        self.output_shard_prefix.as_deref()
    }
}

impl ExecutionContext for Context {
    fn store(&mut self, alias: String, ds: Dataset) { Context::store(self, alias, ds); }
    fn get(&self, name: &str) -> Result<&Dataset, PipelineError> { Context::get(self, name) }
    fn last(&self) -> Result<&Dataset, PipelineError> { Context::last(self) }
    fn last_alias(&self) -> Option<String> { Context::last_alias(self) }
    fn resolve_input(&self, name: Option<&str>) -> Result<&Dataset, PipelineError> { Context::resolve_input(self, name) }
    fn list_datasets(&self) -> Vec<&str> { Context::list_datasets(self) }
    fn logger(&mut self) -> &mut dyn PipelineLogger { &mut self.logger }
    fn runtime_config(&self) -> &RuntimeConfig { Context::runtime_config(self) }
    fn get_dataset_def(&self, name: &str) -> Result<&DatasetDef, PipelineError> { Context::get_dataset_def(self, name) }
    fn global_schemas(&self) -> &Option<HashMap<String, HashMap<String, String>>> { Context::global_schemas(self) }
    fn set_current_task(&mut self, name: &str) { Context::set_current_task(self, name); }
    fn publish_task_outputs(&mut self) { Context::publish_task_outputs(self); }
    fn list_task_outputs(&self) -> Vec<String> { Context::list_task_outputs(self) }
    fn set_group_keys(&mut self, keys: HashMap<String, String>) { Context::set_group_keys(self, keys); }
    fn resolve_path_template(&self, path: &str) -> String { Context::resolve_path_template(self, path) }
    fn init_config(&mut self, d: Option<&HashMap<String, DatasetDef>>, s: Option<&HashMap<String, HashMap<String, String>>>) { Context::init_config(self, d, s); }
    fn shared_state(&self) -> SharedState { Context::shared_state(self) }
    fn set_files(&mut self, fs: FileSet) { Context::set_files(self, fs); }
    fn take_files(&mut self) -> Option<FileSet> { Context::take_files(self) }
    fn store_file_set(&mut self, name: String, fs: FileSet) { Context::store_file_set(self, name, fs); }
    fn get_file_set(&self, name: &str) -> Option<&FileSet> { Context::get_file_set(self, name) }
    fn find_paired_file_set(&self, shard_key: &[String]) -> Option<&FileSet> { Context::find_paired_file_set(self, shard_key) }
    fn set_temp_root(&mut self, root: PathBuf) { Context::set_temp_root(self, root); }
    fn step_temp_dir(&mut self, op_name: &str) -> PathBuf { Context::step_temp_dir(self, op_name) }
    fn step_temp_dir_root(&self) -> PathBuf { Context::step_temp_dir_root(self) }
    fn cleanup_temp(&self) { Context::cleanup_temp(self); }
    fn allocate_read_staging_dir(&mut self) -> PathBuf { Context::allocate_read_staging_dir(self) }
    fn read_staging_dirs(&self) -> &[PathBuf] { Context::read_staging_dirs(self) }
    fn cleanup_read_staging(&mut self, except_paths: &[PathBuf]) {
        Context::cleanup_read_staging(self, except_paths);
    }
    fn io_registry(&self) -> &IoRegistry { &self.io_registry }
    fn set_pipeline_hints(&mut self, hints: PipelineHints) { Context::set_pipeline_hints(self, hints); }
    fn pipeline_hints(&self) -> &PipelineHints { Context::pipeline_hints(self) }
    fn write_merge_mode(&self, input_alias: &str) -> WriteMergeMode {
        self.pipeline_hints.write_merge_mode(input_alias)
    }
    fn group_by_defer_merge(&self, alias: &str) -> bool {
        self.pipeline_hints.group_by_defer_merge(alias)
    }
    fn is_warning_acked(&self, code: &str) -> bool {
        self.pipeline_hints.is_warning_acked(code)
    }
    fn resolve_work_dir(&mut self, op_name: &str) -> PathBuf {
        Context::resolve_work_dir(self, op_name)
    }
    fn set_stage_work_dir(&mut self, dir: Option<PathBuf>) {
        Context::set_stage_work_dir(self, dir);
    }
    fn set_final_stage_dir(&mut self, dir: Option<PathBuf>) {
        Context::set_final_stage_dir(self, dir);
    }
    fn sql_materialize(&self) -> bool {
        Context::sql_materialize(self)
    }
    fn sql_cache_enabled(&self) -> bool {
        Context::sql_cache_enabled(self)
    }
    fn stage_cache(&self) -> Option<&StageCache> {
        Some(Context::stage_cache(self))
    }
    fn set_sql_materialize(&mut self, enabled: bool) {
        Context::set_sql_materialize(self, enabled);
    }
    fn source_key(&self) -> Option<&str> {
        Context::source_key(self)
    }
    fn set_source_key(&mut self, key: String) {
        Context::set_source_key(self, key);
    }
    fn parent_stage_key(&self) -> Option<&str> {
        Context::parent_stage_key(self)
    }
    fn set_parent_stage_key(&mut self, key: String) {
        Context::set_parent_stage_key(self, key);
    }
    fn output_shard_prefix(&self) -> Option<&str> {
        Context::output_shard_prefix(self)
    }
    fn set_output_shard_prefix(&mut self, prefix: Option<String>) {
        Context::set_output_shard_prefix(self, prefix);
    }
    fn session(&self) -> Option<&ElephantSession> {
        Context::session(self)
    }
    fn session_arc(&self) -> Option<Arc<ElephantSession>> {
        Context::session_arc(self)
    }
}

#[cfg(test)]
mod runtime_config_tests {
    use super::RuntimeConfig;
    use elephant_common::config::Step;

    fn empty_step() -> Step {
        Step {
            operation: "read".into(),
            ..Default::default()
        }
    }

    #[test]
    fn resolve_read_threads_inherits_n_threads() {
        let cfg = RuntimeConfig {
            n_threads: Some(8),
            read_threads: None,
            ..RuntimeConfig::default()
        };
        assert_eq!(cfg.resolve_read_threads(&empty_step()), 8);
    }

    #[test]
    fn resolve_read_threads_step_overrides_execution() {
        let cfg = RuntimeConfig {
            n_threads: Some(8),
            read_threads: Some(2),
            ..RuntimeConfig::default()
        };
        let mut step = empty_step();
        step.read_threads = Some(4);
        assert_eq!(cfg.resolve_read_threads(&step), 4);
    }

    #[test]
    fn resolve_read_threads_explicit_execution() {
        let cfg = RuntimeConfig {
            n_threads: Some(8),
            read_threads: Some(3),
            ..RuntimeConfig::default()
        };
        assert_eq!(cfg.resolve_read_threads(&empty_step()), 3);
    }

    #[test]
    fn allocate_read_staging_dir_uses_uuid_v4() {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut cfg = RuntimeConfig::default();
        cfg.workspace = dir.path().display().to_string();
        let mut ctx = super::Context::new(cfg);
        let staging = ctx.allocate_read_staging_dir();
        let uuid = staging
            .file_name()
            .and_then(|n| n.to_str())
            .expect("uuid dir name");
        assert!(
            uuid::Uuid::parse_str(uuid).is_ok(),
            "staging dir should be UUID v4, got {uuid}"
        );
        assert!(staging.starts_with(dir.path().join("read")));
    }
}