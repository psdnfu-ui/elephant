//! 组级隔离 Context：继承 SharedState，独立 datasets / FileSet / group_keys。

use std::collections::HashMap;
use std::path::PathBuf;

use arrow::record_batch::RecordBatch;
use elephant_common::error::PipelineError;
use elephant_common::FileSet;
use elephant_common::config::DatasetDef;
use elephant_storage::IoRegistry;

use crate::logging::PipelineLogger;

use crate::runtime::context::{
    Context, Dataset, ExecutionContext, RuntimeConfig, SharedState,
};

/// 子 pipeline 专用上下文，不污染父级 datasets。
pub struct GroupScope {
    inner: Context,
}

impl GroupScope {
    pub fn new(
        parent: &dyn ExecutionContext,
        group_keys: HashMap<String, String>,
        temp_root: PathBuf,
    ) -> Self {
        let mut inner = Context::from_shared(parent.shared_state());
        inner.set_temp_root(temp_root);
        inner.set_group_keys(group_keys);
        inner.set_pipeline_hints(parent.pipeline_hints().clone());
        Self { inner }
    }

    pub fn inner_mut(&mut self) -> &mut Context {
        &mut self.inner
    }
}

impl ExecutionContext for GroupScope {
    fn store(&mut self, alias: String, ds: Dataset) {
        self.inner.store(alias, ds);
    }
    fn get(&self, name: &str) -> Result<&Dataset, PipelineError> {
        self.inner.get(name)
    }
    fn last(&self) -> Result<&Dataset, PipelineError> {
        self.inner.last()
    }
    fn last_alias(&self) -> Option<String> {
        self.inner.last_alias()
    }
    fn resolve_input(&self, name: Option<&str>) -> Result<&Dataset, PipelineError> {
        self.inner.resolve_input(name)
    }
    fn list_datasets(&self) -> Vec<&str> {
        self.inner.list_datasets()
    }
    fn logger(&mut self) -> &mut dyn PipelineLogger {
        self.inner.logger()
    }
    fn runtime_config(&self) -> &RuntimeConfig {
        self.inner.runtime_config()
    }
    fn get_dataset_def(&self, name: &str) -> Result<&DatasetDef, PipelineError> {
        self.inner.get_dataset_def(name)
    }
    fn global_schemas(&self) -> &Option<HashMap<String, HashMap<String, String>>> {
        self.inner.global_schemas()
    }
    fn set_current_task(&mut self, name: &str) {
        self.inner.set_current_task(name);
    }
    fn publish_task_outputs(&mut self) {
        self.inner.publish_task_outputs();
    }
    fn list_task_outputs(&self) -> Vec<String> {
        self.inner.list_task_outputs()
    }
    fn set_group_keys(&mut self, keys: HashMap<String, String>) {
        self.inner.set_group_keys(keys);
    }
    fn resolve_path_template(&self, path: &str) -> String {
        self.inner.resolve_path_template(path)
    }
    fn init_config(
        &mut self,
        d: Option<&HashMap<String, DatasetDef>>,
        s: Option<&HashMap<String, HashMap<String, String>>>,
    ) {
        self.inner.init_config(d, s);
    }
    fn shared_state(&self) -> SharedState {
        self.inner.shared_state()
    }
    fn set_files(&mut self, fs: FileSet) {
        self.inner.set_files(fs);
    }
    fn take_files(&mut self) -> Option<FileSet> {
        self.inner.take_files()
    }
    fn store_file_set(&mut self, name: String, fs: FileSet) {
        self.inner.store_file_set(name, fs);
    }
    fn get_file_set(&self, name: &str) -> Option<&FileSet> {
        self.inner.get_file_set(name)
    }
    fn find_paired_file_set(&self, shard_key: &[String]) -> Option<&FileSet> {
        self.inner.find_paired_file_set(shard_key)
    }
    fn set_temp_root(&mut self, root: PathBuf) {
        self.inner.set_temp_root(root);
    }
    fn step_temp_dir(&mut self, op_name: &str) -> PathBuf {
        self.inner.step_temp_dir(op_name)
    }
    fn step_temp_dir_root(&self) -> PathBuf {
        self.inner.step_temp_dir_root()
    }
    fn cleanup_temp(&self) {
        self.inner.cleanup_temp();
    }
    fn allocate_read_staging_dir(&mut self) -> PathBuf {
        self.inner.allocate_read_staging_dir()
    }
    fn read_staging_dirs(&self) -> &[PathBuf] {
        self.inner.read_staging_dirs()
    }
    fn cleanup_read_staging(&mut self, except_paths: &[PathBuf]) {
        self.inner.cleanup_read_staging(except_paths);
    }
    fn io_registry(&self) -> &IoRegistry {
        self.inner.io_registry()
    }
    fn set_pipeline_hints(&mut self, hints: elephant_common::PipelineHints) {
        self.inner.set_pipeline_hints(hints);
    }
    fn pipeline_hints(&self) -> &elephant_common::PipelineHints {
        self.inner.pipeline_hints()
    }
    fn write_merge_mode(&self, input_alias: &str) -> elephant_common::WriteMergeMode {
        self.inner.write_merge_mode(input_alias)
    }
    fn group_by_defer_merge(&self, alias: &str) -> bool {
        self.inner.group_by_defer_merge(alias)
    }
    fn is_warning_acked(&self, code: &str) -> bool {
        self.inner.is_warning_acked(code)
    }
}

/// 将 batch 写入组内输入 FileSet。
pub fn seed_group_input(
    scope: &mut GroupScope,
    alias: &str,
    batch: RecordBatch,
    temp_dir: &std::path::Path,
) -> Result<(), PipelineError> {
    if batch.num_rows() == 0 {
        scope.store(alias.to_string(), Dataset::empty());
        return Ok(());
    }
    std::fs::create_dir_all(temp_dir)?;
    let path = temp_dir.join("input.parquet");
    let schema = batch.schema();
    elephant_common::write_parquet_batches(&path, &schema, &[batch])?;
    scope.store(
        alias.to_string(),
        Dataset::Batches(vec![RecordBatch::new_empty(schema)]),
    );
    scope.store_file_set(alias.to_string(), FileSet::single(path));
    Ok(())
}
