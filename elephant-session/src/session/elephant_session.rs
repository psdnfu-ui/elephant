//! ElephantSession builder 与表注册。

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use elephant_common::error::PipelineError;
use elephant_common::config::{Step, TargetDef};
use elephant_common::{shard_disk_stats, FileSet, PipelineHints, WriteMergeMode};
use elephant_storage::{WorkspaceCatalog, WorkspaceEnv};

use crate::logging::Logger;
use crate::physical::operations::OpRegistry;
use crate::runtime::{Context, ExecutionContext, RuntimeConfig};
use crate::sql::{DataFrame, DataFrameReader, LogicalPlan, SaveMode, SqlResult, TableCatalog};
use crate::sql::engine::execute_sql;

/// CREATE TABLE 注册结果。
#[derive(Debug, Clone)]
pub struct TableStats {
    pub row_count: usize,
    pub columns: Vec<(String, String)>,
}

/// 共享 Session 句柄。
pub(crate) type SessionRef = Arc<ElephantSessionInner>;

/// ElephantSession — SparkSession 等价物。
#[derive(Clone)]
pub struct ElephantSession {
    inner: SessionRef,
}

pub(crate) struct ElephantSessionInner {
    runtime_cfg: Mutex<RuntimeConfig>,
    tables: Mutex<HashMap<String, FileSet>>,
    lazy_views: Mutex<HashMap<String, LogicalPlan>>,
}

/// Builder（对齐 SparkSession.builder()）。
pub struct ElephantSessionBuilder {
    app_name: String,
    warehouse: PathBuf,
    workspace: PathBuf,
    conf: HashMap<String, String>,
    log_level: String,
    log_sink: Option<Arc<dyn crate::logging::LogSink>>,
}

impl Default for ElephantSessionBuilder {
    fn default() -> Self {
        Self {
            app_name: "elephant".into(),
            warehouse: PathBuf::from("./warehouse"),
            workspace: PathBuf::from("./.workspace"),
            conf: HashMap::new(),
            log_level: "info".into(),
            log_sink: None,
        }
    }
}

impl ElephantSessionBuilder {
    pub fn app_name(mut self, name: impl Into<String>) -> Self {
        self.app_name = name.into();
        self
    }

    pub fn warehouse(mut self, path: impl Into<PathBuf>) -> Self {
        self.warehouse = path.into();
        self
    }

    pub fn workspace(mut self, path: impl Into<PathBuf>) -> Self {
        self.workspace = path.into();
        self
    }

    pub fn config(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.conf.insert(key.into(), value.into());
        self
    }

    pub fn log_sink(mut self, sink: Arc<dyn crate::logging::LogSink>) -> Self {
        self.log_sink = Some(sink);
        self
    }

    pub fn build(self) -> Result<ElephantSession, PipelineError> {
        let env = WorkspaceEnv::ensure(&self.workspace)
            .map_err(PipelineError::Config)?;

        let mut runtime_cfg = RuntimeConfig {
            workspace: self.workspace.display().to_string(),
            log_level: self.log_level,
            ..RuntimeConfig::default()
        };
        runtime_cfg.apply_env_config(env.config());
        if runtime_cfg.n_threads.is_none() {
            runtime_cfg.n_threads = Some(
                std::thread::available_parallelism()
                    .map(|n| n.get())
                    .unwrap_or(4),
            );
        }

        for (key, value) in &self.conf {
            runtime_cfg
                .apply_conf_key(key, value)
                .map_err(PipelineError::Config)?;
        }
        runtime_cfg.log_sink = self.log_sink;

        let catalog = WorkspaceCatalog::load(&self.workspace).map_err(PipelineError::Config)?;
        let preloaded = catalog.to_file_sets();

        let inner = Arc::new(ElephantSessionInner {
            runtime_cfg: Mutex::new(runtime_cfg),
            tables: Mutex::new(preloaded),
            lazy_views: Mutex::new(HashMap::new()),
        });

        Ok(ElephantSession { inner })
    }
}

impl ElephantSession {
    pub fn builder() -> ElephantSessionBuilder {
        ElephantSessionBuilder::default()
    }

    pub fn conf(&self) -> RuntimeConfig {
        self.inner.runtime_cfg.lock().unwrap().clone()
    }

    pub(crate) fn session_ref(&self) -> SessionRef {
        self.inner.clone()
    }

    pub fn sql(&self, statement: &str) -> Result<SqlResult, PipelineError> {
        execute_sql(self, statement)
    }

    /// 将 pipeline FileSet 注册为 TEMP 表，供后续 SQL 引用。
    pub fn register_temp_file_set(&self, name: &str, fs: FileSet) -> Result<(), PipelineError> {
        self.inner.register_temp_file_set(name, fs)
    }

    /// 执行单个 pipeline Step，纳入 SQL 缓存体系。
    ///
    /// `operation: sql` 步骤内部已有完整 SQL 缓存路径，此方法对其透传。
    pub(crate) fn execute_pipeline_step(
        &self,
        step: &Step,
        ctx: &mut Context,
    ) -> Result<(), PipelineError> {
        self.inner.execute_pipeline_step(step, ctx)
    }

    pub(crate) fn materialize_sql_plan(
        &self,
        plan: &LogicalPlan,
    ) -> Result<(FileSet, Context), PipelineError> {
        self.inner.materialize_sql_plan(plan)
    }

    pub fn set_conf(&self, key: &str, value: &str) -> Result<(), PipelineError> {
        let workspace = {
            let cfg = self
                .inner
                .runtime_cfg
                .lock()
                .map_err(|_| PipelineError::Config("session lock poisoned".into()))?;
            cfg.workspace.clone()
        };

        let mut env = WorkspaceEnv::ensure(Path::new(&workspace))
            .map_err(PipelineError::Config)?;
        env.set(key, value).map_err(PipelineError::Config)?;

        let mut cfg = self
            .inner
            .runtime_cfg
            .lock()
            .map_err(|_| PipelineError::Config("session lock poisoned".into()))?;
        cfg.apply_env_config(env.config());
        Ok(())
    }

    pub fn describe_table(&self, name: &str) -> Result<Vec<(String, String)>, PipelineError> {
        let fs = self
            .inner
            .tables
            .lock()
            .map_err(|_| PipelineError::Config("session lock poisoned".into()))?
            .get(name)
            .cloned()
            .ok_or_else(|| PipelineError::Config(format!("table not found: {name}")))?;
        fs.schema_with_types()
    }

    pub fn read(&self) -> DataFrameReader {
        DataFrameReader::new(self.inner.clone())
    }

    pub fn table(&self, name: &str) -> Result<DataFrame, PipelineError> {
        Ok(DataFrame::new(
            LogicalPlan::table(name),
            self.inner.clone(),
        ))
    }

    pub fn catalog(&self) -> TableCatalog<'_> {
        TableCatalog::new(self)
    }

    pub(crate) fn register_table(
        &self,
        name: &str,
        df: DataFrame,
        persist: bool,
    ) -> Result<TableStats, PipelineError> {
        self.inner.register_table(name, df, persist)
    }

    pub(crate) fn list_tables(&self) -> Vec<String> {
        self.inner.list_tables()
    }

    pub(crate) fn drop_table(&self, name: &str, if_exists: bool) -> Result<bool, PipelineError> {
        self.inner.drop_table(name, if_exists)
    }

    pub(crate) fn save_as_table(
        &self,
        df: &DataFrame,
        name: &str,
        mode: SaveMode,
    ) -> Result<(), PipelineError> {
        self.inner.save_as_table(df, name, mode)
    }

    pub(crate) fn write_file_set(
        &self,
        fs: &FileSet,
        plan: &LogicalPlan,
        ctx: &mut Context,
        path: &str,
        format: &str,
    ) -> Result<(), PipelineError> {
        self.inner.write_file_set(fs, plan, ctx, path, format)
    }
}

impl ElephantSessionInner {
    pub(crate) fn table_file_set(&self, name: &str) -> Option<FileSet> {
        self.tables.lock().ok()?.get(name).cloned()
    }

    pub(crate) fn register_temp_file_set(&self, name: &str, fs: FileSet) -> Result<(), PipelineError> {
        self.tables
            .lock()
            .map_err(|_| PipelineError::Config("session lock poisoned".into()))?
            .insert(name.to_string(), fs);
        Ok(())
    }

    pub(crate) fn register_table(
        &self,
        name: &str,
        df: DataFrame,
        persist: bool,
    ) -> Result<TableStats, PipelineError> {
        let cfg = self
            .runtime_cfg
            .lock()
            .map_err(|_| PipelineError::Config("session lock poisoned".into()))?
            .clone();
        let source = scan_source_path(df.plan());

        if persist && let Some(ref src) = source {
            let mut logger = Logger::new(cfg.log_file.as_deref(), &cfg.log_level);
            logger.info(&format!("CREATE TABLE '{name}': read 开始, source={src}"));
        }

        let (mut fs, mut ctx) = self.materialize_plan_with_ctx(df.plan(), !persist)?;
        let row_count = fs.row_count()?;
        let columns = fs.schema_with_types()?;

        if persist {
            let staging = ctx.read_staging_dirs().last().cloned();
            let staging_display = staging
                .as_ref()
                .map(|p| p.display().to_string())
                .unwrap_or_default();
            ctx.logger().info(&format!(
                "CREATE TABLE '{name}': read 完成, staging={staging_display}, {} 片, {row_count} 行",
                fs.len(),
            ));

            let workspace = cfg.workspace.clone();
            ctx.logger().info(&format!(
                "CREATE TABLE '{name}': shard 入库开始 → tables/{name}/"
            ));

            let mut catalog =
                WorkspaceCatalog::load(Path::new(&workspace)).map_err(PipelineError::Config)?;
            let (moved_fs, move_stats) = catalog
                .register_table(name, &fs)
                .map_err(PipelineError::Config)?;
            fs = moved_fs;
            catalog.save().map_err(PipelineError::Config)?;

            let disk = shard_disk_stats(fs.files());
            ctx.logger().info(&format!(
                "CREATE TABLE '{name}': shard 入库完成, {} 片, 磁盘 {:.1}~{:.1}MB/片",
                move_stats.shard_count, disk.min_mb, disk.max_mb,
            ));

            let keep: Vec<PathBuf> = fs.files().to_vec();
            ctx.cleanup_read_staging(&keep);
            if let Some(staging_path) = staging {
                ctx.logger().info(&format!(
                    "CREATE TABLE '{name}': 已清理 read staging {}",
                    staging_path.display()
                ));
            }
        }

        self.tables
            .lock()
            .map_err(|_| PipelineError::Config("session lock poisoned".into()))?
            .insert(name.to_string(), fs);
        self.lazy_views
            .lock()
            .map_err(|_| PipelineError::Config("session lock poisoned".into()))?
            .insert(name.to_string(), df.plan().clone());

        Ok(TableStats {
            row_count,
            columns,
        })
    }

    pub(crate) fn list_tables(&self) -> Vec<String> {
        self.tables
            .lock()
            .map(|t| t.keys().cloned().collect())
            .unwrap_or_default()
    }

    /// 删除表或视图。返回 `true` 表示已删除，`false` 表示 `if_exists` 且不存在。
    pub(crate) fn drop_table(&self, name: &str, if_exists: bool) -> Result<bool, PipelineError> {
        let exists = self
            .tables
            .lock()
            .map_err(|_| PipelineError::Config("session lock poisoned".into()))?
            .contains_key(name);

        if !exists {
            if if_exists {
                return Ok(false);
            }
            return Err(PipelineError::Config(format!("table not found: {name}")));
        }

        self.tables
            .lock()
            .map_err(|_| PipelineError::Config("session lock poisoned".into()))?
            .remove(name);
        if let Ok(mut views) = self.lazy_views.lock() {
            views.remove(name);
        }

        let workspace = self
            .runtime_cfg
            .lock()
            .map_err(|_| PipelineError::Config("session lock poisoned".into()))?
            .workspace
            .clone();
        let mut catalog =
            WorkspaceCatalog::load(Path::new(&workspace)).map_err(PipelineError::Config)?;
        catalog
            .drop_table(name)
            .map_err(PipelineError::Config)?;
        catalog.save().map_err(PipelineError::Config)?;

        Ok(true)
    }

    pub(crate) fn materialize_plan(
        &self,
        plan: &LogicalPlan,
    ) -> Result<FileSet, PipelineError> {
        let (fs, _) = self.materialize_plan_with_ctx(plan, true)?;
        Ok(fs)
    }

    pub(crate) fn collect_preview(
        &self,
        plan: &LogicalPlan,
    ) -> Result<crate::sql::QueryPreview, PipelineError> {
        let row_limit = plan.display_row_limit();
        let (file_set, mut ctx) = self.materialize_plan_with_ctx(plan, true)?;
        Ok(crate::sql::QueryPreview {
            file_set,
            preview_batches: ctx.take_preview_batches(),
            row_limit,
        })
    }

    fn materialize_plan_with_ctx(
        &self,
        plan: &LogicalPlan,
        cleanup_read: bool,
    ) -> Result<(FileSet, Context), PipelineError> {
        let cfg = self
            .runtime_cfg
            .lock()
            .map_err(|_| PipelineError::Config("session lock poisoned".into()))?
            .clone();
        let mut ctx = Context::new(cfg);
        ctx.set_sql_materialize(true);
        ctx.set_preview_capture(plan.display_row_limit().is_some());
        let fs = self.execute_plan(plan, &mut ctx, "__out")?;
        if cleanup_read {
            ctx.cleanup_read_staging(fs.files());
        }
        if let Some(first) = fs.files().first() {
            ctx.set_final_stage_dir(first.parent().map(Path::to_path_buf));
        }
        Ok((fs, ctx))
    }

    pub(crate) fn materialize_sql_plan(
        &self,
        plan: &LogicalPlan,
    ) -> Result<(FileSet, Context), PipelineError> {
        self.materialize_plan_with_ctx(plan, true)
    }

    pub(crate) fn write_file_set(
        &self,
        fs: &FileSet,
        plan: &LogicalPlan,
        ctx: &mut Context,
        path: &str,
        format: &str,
    ) -> Result<(), PipelineError> {
        let alias = "__write_in";
        ctx.set_sql_materialize(true);
        ctx.store_file_set(alias.into(), fs.clone());

        let mut hints = PipelineHints::default();
        apply_write_pipeline_hints(plan, &mut hints, alias);
        ctx.set_pipeline_hints(hints);

        let step = Step {
            operation: "write".into(),
            input: Some(alias.into()),
            target: Some(make_target(path, format)),
            ..Default::default()
        };

        OpRegistry::default().execute(&step, ctx)
    }

    pub(crate) fn write_dataframe(
        &self,
        df: &DataFrame,
        path: &str,
        format: &str,
        _mode: SaveMode,
    ) -> Result<(), PipelineError> {
        let (fs, mut ctx) = self.materialize_sql_plan(df.plan())?;
        self.write_file_set(&fs, df.plan(), &mut ctx, path, format)
    }

    pub(crate) fn save_as_table(
        &self,
        df: &DataFrame,
        name: &str,
        _mode: SaveMode,
    ) -> Result<(), PipelineError> {
        self.register_table(name, df.clone(), true)?;
        Ok(())
    }
}

fn apply_write_pipeline_hints(plan: &LogicalPlan, hints: &mut PipelineHints, write_alias: &str) {
    if group_by_is_write_root(plan) {
        hints.group_by_partial.insert(write_alias.to_string());
        hints
            .write_merge
            .insert(write_alias.to_string(), WriteMergeMode::GroupKeyMerge);
    }
}

fn group_by_is_write_root(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::GroupBy { .. } => true,
        LogicalPlan::Limit { input, .. } | LogicalPlan::Sort { input, .. } => {
            group_by_is_write_root(input)
        }
        _ => false,
    }
}

fn scan_source_path(plan: &LogicalPlan) -> Option<String> {
    match plan {
        LogicalPlan::Scan { paths, .. } => paths.first().cloned(),
        LogicalPlan::Filter { input, .. }
        | LogicalPlan::InSubqueryFilter { input, .. }
        | LogicalPlan::Project { input, .. }
        | LogicalPlan::Limit { input, .. } => scan_source_path(input),
        _ => None,
    }
}

fn make_target(path: &str, target_type: &str) -> TargetDef {
    TargetDef {
        target_type: target_type.into(),
        path: path.into(),
        command: None,
        args: None,
        confirm: true,
        has_header: true,
        separator: ",".into(),
        remote: None,
    }
}
