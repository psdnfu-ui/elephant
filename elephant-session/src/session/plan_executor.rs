//! SQL LogicalPlan 物化 + 阶段缓存。

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use elephant_common::config::{ConditionRule, GlobColumnsSpec, SourceDef, SourceOrRef, Step, TargetDef};
use elephant_common::error::PipelineError;
use elephant_common::FileSet;

use crate::cache::{
    combine_stage_keys, new_manifest, node_stage_key, node_stage_key_str, scan_source_key,
    table_source_key, StageFingerprint,
};
use crate::physical::operations::OpRegistry;
use crate::runtime::{Context, Dataset, ExecutionContext};
use crate::sql::{CsvScanOptions, LogicalPlan, ScanFormat};

use super::elephant_session::ElephantSessionInner;

impl ElephantSessionInner {
    pub(crate) fn execute_plan(
        &self,
        plan: &LogicalPlan,
        ctx: &mut Context,
        out_alias: &str,
    ) -> Result<FileSet, PipelineError> {
        match plan {
            LogicalPlan::Scan {
                paths,
                format,
                csv_options,
                glob_columns,
                ..
            } => {
                let fmt = match format {
                    ScanFormat::Parquet => "parquet",
                    ScanFormat::Csv => "csv",
                };
                let path = paths
                    .first()
                    .cloned()
                    .ok_or_else(|| PipelineError::Config("scan: empty path".into()))?;
                let source_key = scan_source_key(paths);
                ctx.set_source_key(source_key.clone());
                let cfg = ctx.runtime_config();
                let parent = source_key.clone();
                let (has_header, column_names, separator) = csv_options
                    .as_ref()
                    .map(|o| {
                        (
                            o.has_header,
                            o.column_names.clone(),
                            o.separator.clone(),
                        )
                    })
                    .unwrap_or((true, None, ",".into()));
                let stage_key = node_stage_key(
                    &parent,
                    "scan",
                    &serde_json::json!({
                        "paths": paths,
                        "format": fmt,
                        "has_header": has_header,
                        "column_names": column_names,
                        "separator": separator,
                        "glob_columns": format!("{glob_columns:?}"),
                    }),
                    cfg,
                );
                let fp = StageFingerprint::new(source_key, stage_key);
                let csv_opts = csv_options.clone();
                let glob_cols = glob_columns.clone();
                self.maybe_cached(ctx, fp, &parent, "scan", |ctx| {
                    let step = Step {
                        operation: "read".into(),
                        alias: Some(out_alias.into()),
                        source: Some(make_source(
                            &path,
                            fmt,
                            csv_opts.as_ref(),
                            glob_cols.as_ref(),
                        )),
                        ..Default::default()
                    };
                    OpRegistry::default().execute(&step, ctx)?;
                    Self::take_file_set(ctx, out_alias)
                })
            }
            LogicalPlan::TableScan { name } => {
                ctx.logger().progress("table_scan");
                let fs = self
                    .table_file_set(name)
                    .ok_or_else(|| PipelineError::Config(format!("table not found: {name}")))?;
                let cfg = ctx.runtime_config();
                let source_key = table_source_key(name, &fs);
                let stage_key = node_stage_key(
                    &source_key,
                    "table_scan",
                    &serde_json::json!({ "name": name }),
                    cfg,
                );
                ctx.set_source_key(source_key);
                ctx.set_parent_stage_key(stage_key);
                ctx.store_file_set(out_alias.into(), fs.clone());
                Ok(fs)
            }
            LogicalPlan::Filter { input, conditions } => {
                self.execute_plan(input, ctx, "__filter_in")?;
                let parent = Self::parent_key(ctx)?;
                let source_key = Self::source_key(ctx)?;
                let cfg = ctx.runtime_config();
                let stage_key = node_stage_key_str(
                    &parent,
                    "filter",
                    &format!("conditions={conditions:?}"),
                    cfg,
                );
                let fp = StageFingerprint::new(source_key, stage_key);
                let step = Step {
                    operation: "filter".into(),
                    input: Some("__filter_in".into()),
                    alias: Some(out_alias.into()),
                    conditions: Some(conditions.clone()),
                    ..Default::default()
                };
                let fs = self.cached_step(ctx, fp, &parent, "filter", out_alias, &step)?;
                ctx.store_file_set(out_alias.into(), fs.clone());
                Ok(fs)
            }
            LogicalPlan::InSubqueryFilter {
                input,
                column,
                subquery,
                subquery_column,
                negated,
            } => {
                let sub_fs = self.execute_plan(subquery, ctx, "__in_subq")?;
                let values = crate::physical::operations::conditions::collect_distinct_yaml_values(
                    &sub_fs,
                    subquery_column,
                )?;
                let op = if *negated { "notin" } else { "isin" };
                let conditions = vec![ConditionRule {
                    column: column.clone(),
                    op: op.into(),
                    value: serde_yaml::Value::Sequence(values),
                }];
                self.execute_plan(input, ctx, "__in_filter_in")?;
                let parent = Self::parent_key(ctx)?;
                let source_key = Self::source_key(ctx)?;
                let cfg = ctx.runtime_config();
                let stage_key = node_stage_key_str(
                    &parent,
                    "filter",
                    &format!(
                        "in_subquery column={column} sub_col={subquery_column} negated={negated} conditions={conditions:?}"
                    ),
                    cfg,
                );
                let fp = StageFingerprint::new(source_key, stage_key);
                let step = Step {
                    operation: "filter".into(),
                    input: Some("__in_filter_in".into()),
                    alias: Some(out_alias.into()),
                    conditions: Some(conditions),
                    ..Default::default()
                };
                let fs = self.cached_step(ctx, fp, &parent, "filter", out_alias, &step)?;
                ctx.store_file_set(out_alias.into(), fs.clone());
                Ok(fs)
            }
            LogicalPlan::Project { input, columns } => {
                if let LogicalPlan::Transform {
                    input: tin,
                    transforms,
                    input_columns,
                } = input.as_ref()
                {
                    if columns.is_some() {
                        self.execute_plan(tin, ctx, "__transform_in")?;
                        let parent = Self::parent_key(ctx)?;
                        let source_key = Self::source_key(ctx)?;
                        let cfg = ctx.runtime_config();
                        let stage_key = node_stage_key_str(
                            &parent,
                            "transform",
                            &format!(
                                "transforms={transforms:?};input_columns={input_columns:?};output_columns={columns:?}"
                            ),
                            cfg,
                        );
                        let fp = StageFingerprint::new(source_key, stage_key);
                        let step = Step {
                            operation: "transform".into(),
                            input: Some("__transform_in".into()),
                            alias: Some(out_alias.into()),
                            transforms: Some(transforms.clone()),
                            input_columns: input_columns.clone(),
                            output_columns: columns.clone(),
                            ..Default::default()
                        };
                        let fs = self.cached_step(ctx, fp, &parent, "transform", out_alias, &step)?;
                        ctx.store_file_set(out_alias.into(), fs.clone());
                        return Ok(fs);
                    }
                }
                self.execute_plan(input, ctx, "__proj_in")?;
                if let Some(cols) = columns {
                    let parent = Self::parent_key(ctx)?;
                    let source_key = Self::source_key(ctx)?;
                    let cfg = ctx.runtime_config();
                    let stage_key = node_stage_key(
                        &parent,
                        "project",
                        &serde_json::json!({ "columns": cols }),
                        cfg,
                    );
                    let fp = StageFingerprint::new(source_key, stage_key);
                    let cols = cols.clone();
                    let fs = self.maybe_cached(ctx, fp, &parent, "project", |ctx| {
                        use crate::physical::operations::common::{
                            apply_columns, resolve_shard_prefix, store_shard_map_output,
                        };
                        use crate::physical::shard::{shard_map, MapConfig};
                        let prefix = resolve_shard_prefix(ctx, "shard");
                        let out_fs = shard_map(
                            &Step::default(),
                            ctx,
                            "__proj_in",
                            "project",
                            &prefix,
                            MapConfig::byte_budget(),
                            move |batch| apply_columns(&batch, Some(&cols)),
                        )?;
                        store_shard_map_output(ctx, out_alias, out_fs.clone())?;
                        Ok(out_fs)
                    })?;
                    ctx.store_file_set(out_alias.into(), fs.clone());
                    Ok(fs)
                } else {
                    let fs = ctx
                        .get_file_set("__proj_in")
                        .cloned()
                        .ok_or_else(|| PipelineError::Config("project produced no file set".into()))?;
                    ctx.store_file_set(out_alias.into(), fs.clone());
                    Ok(fs)
                }
            }
            LogicalPlan::Limit { input, n } => {
                use crate::physical::operations::common::{
                    resolve_shard_prefix, store_shard_map_output,
                };
                use crate::physical::shard::{shard_map, MapConfig};

                self.execute_plan(input, ctx, "__limit_in")?;
                let parent = Self::parent_key(ctx)?;
                let source_key = Self::source_key(ctx)?;
                let cfg = ctx.runtime_config();
                let stage_key =
                    node_stage_key(&parent, "limit", &serde_json::json!({ "n": n }), cfg);
                let fp = StageFingerprint::new(source_key, stage_key);
                let n = *n;
                let fs = self.maybe_cached(ctx, fp, &parent, "limit", |ctx| {
                    let remaining = Arc::new(AtomicUsize::new(n));
                    let rem = remaining.clone();
                    let prefix = resolve_shard_prefix(ctx, "shard");
                    let capture = ctx.preview_capture_enabled();
                    let preview_store = ctx.preview_batches_arc();
                    let out_fs = shard_map(
                        &Step::default(),
                        ctx,
                        "__limit_in",
                        "limit",
                        &prefix,
                        MapConfig::preserve_layout(),
                        move |batch| {
                            let left = rem.load(Ordering::SeqCst);
                            if left == 0 {
                                return Ok(arrow::record_batch::RecordBatch::new_empty(
                                    batch.schema(),
                                ));
                            }
                            let out = if batch.num_rows() <= left {
                                rem.fetch_sub(batch.num_rows(), Ordering::SeqCst);
                                batch.clone()
                            } else {
                                rem.store(0, Ordering::SeqCst);
                                batch.slice(0, left)
                            };
                            if capture && out.num_rows() > 0 {
                                preview_store.lock().unwrap().push(out.clone());
                            }
                            Ok(out)
                        },
                    )?;
                    store_shard_map_output(ctx, out_alias, out_fs.clone())?;
                    Ok(out_fs)
                })?;
                ctx.store_file_set(out_alias.into(), fs.clone());
                Ok(fs)
            }
            LogicalPlan::Join {
                left,
                right,
                on,
                how,
            } => {
                self.execute_plan(left, ctx, "__join_l")?;
                let left_stage = Self::parent_key(ctx)?;
                self.execute_plan(right, ctx, "__join_r")?;
                let right_stage = Self::parent_key(ctx)?;
                let parent = combine_stage_keys(&[&left_stage, &right_stage]);
                let source_key = Self::source_key(ctx)?;
                let cfg = ctx.runtime_config();
                let stage_key = node_stage_key(
                    &parent,
                    "join",
                    &serde_json::json!({ "on": on, "how": how.as_str() }),
                    cfg,
                );
                let fp = StageFingerprint::new(source_key, stage_key);
                let step = Step {
                    operation: "join".into(),
                    input: Some("__join_l".into()),
                    right: Some(SourceOrRef::Ref {
                        dataset: "__join_r".into(),
                    }),
                    on: Some(on.clone()),
                    how: Some(how.as_str().into()),
                    alias: Some(out_alias.into()),
                    ..Default::default()
                };
                let fs = self.cached_step(ctx, fp, &parent, "join", out_alias, &step)?;
                ctx.store_file_set(out_alias.into(), fs.clone());
                Ok(fs)
            }
            LogicalPlan::GroupBy {
                input,
                keys,
                aggregations,
            } => {
                self.execute_plan(input, ctx, "__gb_in")?;
                let parent = Self::parent_key(ctx)?;
                let source_key = Self::source_key(ctx)?;
                let cfg = ctx.runtime_config();
                let stage_key = node_stage_key_str(
                    &parent,
                    "group_by",
                    &format!("keys={keys:?};aggregations={aggregations:?}"),
                    cfg,
                );
                let fp = StageFingerprint::new(source_key, stage_key);
                let step = Step {
                    operation: "group_by".into(),
                    input: Some("__gb_in".into()),
                    alias: Some(out_alias.into()),
                    group_columns: Some(keys.clone()),
                    aggregations: Some(aggregations.clone()),
                    ..Default::default()
                };
                let fs = self.cached_step(ctx, fp, &parent, "group_by", out_alias, &step)?;
                ctx.store_file_set(out_alias.into(), fs.clone());
                Ok(fs)
            }
            LogicalPlan::Union { inputs } => {
                let mut input_stages = Vec::new();
                for (i, input) in inputs.iter().enumerate() {
                    self.execute_plan(input, ctx, &format!("__union_{i}"))?;
                    input_stages.push(Self::parent_key(ctx)?);
                }
                let parent = combine_stage_keys(
                    &input_stages.iter().map(|s| s.as_str()).collect::<Vec<_>>(),
                );
                let source_key = Self::source_key(ctx)?;
                let cfg = ctx.runtime_config();
                let stage_key = node_stage_key(
                    &parent,
                    "union",
                    &serde_json::json!({ "inputs": inputs.len() }),
                    cfg,
                );
                let fp = StageFingerprint::new(source_key, stage_key);
                let step = Step {
                    operation: "union".into(),
                    inputs: Some(
                        (0..inputs.len())
                            .map(|i| format!("__union_{i}"))
                            .collect(),
                    ),
                    alias: Some(out_alias.into()),
                    ..Default::default()
                };
                let fs = self.cached_step(ctx, fp, &parent, "union", out_alias, &step)?;
                ctx.store_file_set(out_alias.into(), fs.clone());
                Ok(fs)
            }
            LogicalPlan::Sort { input, by, limit } => {
                self.execute_plan(input, ctx, "__sort_in")?;
                let parent = Self::parent_key(ctx)?;
                let source_key = Self::source_key(ctx)?;
                let cfg = ctx.runtime_config();
                let stage_key = node_stage_key(
                    &parent,
                    "sort",
                    &serde_json::json!({ "by": by, "limit": limit }),
                    cfg,
                );
                let fp = StageFingerprint::new(source_key, stage_key);
                let step = Step {
                    operation: "sort".into(),
                    input: Some("__sort_in".into()),
                    alias: Some(out_alias.into()),
                    by: Some(
                        by.iter()
                            .map(|c| elephant_common::config::SortBy {
                                column: c.clone(),
                                order: "asc".into(),
                            })
                            .collect(),
                    ),
                    limit: *limit,
                    ..Default::default()
                };
                let fs = self.cached_step(ctx, fp, &parent, "sort", out_alias, &step)?;
                ctx.store_file_set(out_alias.into(), fs.clone());
                Ok(fs)
            }
            LogicalPlan::Distinct { input } => {
                self.execute_plan(input, ctx, "__dedup_in")?;
                let parent = Self::parent_key(ctx)?;
                let source_key = Self::source_key(ctx)?;
                let cfg = ctx.runtime_config();
                let stage_key = node_stage_key(&parent, "distinct", &serde_json::json!({}), cfg);
                let fp = StageFingerprint::new(source_key, stage_key);
                let step = Step {
                    operation: "dedup".into(),
                    input: Some("__dedup_in".into()),
                    alias: Some(out_alias.into()),
                    ..Default::default()
                };
                let fs = self.cached_step(ctx, fp, &parent, "dedup", out_alias, &step)?;
                ctx.store_file_set(out_alias.into(), fs.clone());
                Ok(fs)
            }
            LogicalPlan::Transform {
                input,
                transforms,
                input_columns,
            } => {
                self.execute_plan(input, ctx, "__transform_in")?;
                let parent = Self::parent_key(ctx)?;
                let source_key = Self::source_key(ctx)?;
                let cfg = ctx.runtime_config();
                let stage_key = node_stage_key_str(
                    &parent,
                    "transform",
                    &format!(
                        "transforms={transforms:?};input_columns={input_columns:?}"
                    ),
                    cfg,
                );
                let fp = StageFingerprint::new(source_key, stage_key);
                let step = Step {
                    operation: "transform".into(),
                    input: Some("__transform_in".into()),
                    alias: Some(out_alias.into()),
                    transforms: Some(transforms.clone()),
                    input_columns: input_columns.clone(),
                    ..Default::default()
                };
                let fs = self.cached_step(ctx, fp, &parent, "transform", out_alias, &step)?;
                ctx.store_file_set(out_alias.into(), fs.clone());
                Ok(fs)
            }
            LogicalPlan::WithColumns { input, expressions } => {
                self.execute_plan(input, ctx, "__withcols_in")?;
                let parent = Self::parent_key(ctx)?;
                let source_key = Self::source_key(ctx)?;
                let cfg = ctx.runtime_config();
                let stage_key = node_stage_key_str(
                    &parent,
                    "with_columns",
                    &format!("expressions={expressions:?}"),
                    cfg,
                );
                let fp = StageFingerprint::new(source_key, stage_key);
                let step = Step {
                    operation: "with_columns".into(),
                    input: Some("__withcols_in".into()),
                    alias: Some(out_alias.into()),
                    expressions: Some(expressions.clone()),
                    ..Default::default()
                };
                let fs = self.cached_step(ctx, fp, &parent, "with_columns", out_alias, &step)?;
                ctx.store_file_set(out_alias.into(), fs.clone());
                Ok(fs)
            }
            LogicalPlan::Sample {
                input,
                n,
                fraction,
                seed,
            } => {
                use crate::physical::operations::sample::global_sample_file_set;

                self.execute_plan(input, ctx, "__sample_in")?;
                let parent = Self::parent_key(ctx)?;
                let source_key = Self::source_key(ctx)?;
                let cfg = ctx.runtime_config();
                let stage_key = node_stage_key_str(
                    &parent,
                    "sample",
                    &format!("n={n:?};fraction={fraction:?};seed={seed:?}"),
                    cfg,
                );
                let fp = StageFingerprint::new(source_key, stage_key);
                let n = *n;
                let fraction = *fraction;
                let seed = *seed;
                let fs = self.maybe_cached(ctx, fp, &parent, "sample", |ctx| {
                    let work_dir = ctx.resolve_work_dir("sample");
                    let in_fs = ctx
                        .get_file_set("__sample_in")
                        .ok_or_else(|| PipelineError::Config("sample input missing".into()))?
                        .clone();
                    let out_fs =
                        global_sample_file_set(&in_fs, n, fraction, seed, &work_dir)?;
                    ctx.store_file_set(out_alias.into(), out_fs.clone());
                    Ok(out_fs)
                })?;
                ctx.store_file_set(out_alias.into(), fs.clone());
                Ok(fs)
            }
        }
    }

    /// 执行单个 pipeline Step，纳入 SQL 缓存体系。
    ///
    /// `operation: sql` 步骤直接委托给 OpRegistry，因为 SqlOp
    /// 内部已通过 `session.sql()` 走完整 SQL 缓存路径。
    pub(crate) fn execute_pipeline_step(
        &self,
        step: &Step,
        ctx: &mut Context,
    ) -> Result<(), PipelineError> {
        // sql 步骤自带缓存路径（SqlOp → session.sql() → execute_plan）
        if step.operation == "sql" {
            return OpRegistry::default().execute(step, ctx);
        }

        let alias = step
            .alias
            .clone()
            .unwrap_or_else(|| format!("_pipe_{}", step.operation));

        let parent = Self::parent_key(ctx).unwrap_or_else(|_| "pipeline_root".to_string());
        let source_key = Self::source_key(ctx).unwrap_or_else(|_| "pipeline".to_string());
        let cfg = ctx.runtime_config();

        // 用 Step 的 Debug 表示作为稳定的缓存指纹
        let step_fingerprint = format!("{:?}", step);
        let stage_key =
            node_stage_key_str(&parent, &step.operation, &step_fingerprint, cfg);
        let fp = StageFingerprint::new(source_key, stage_key);

        // 尝试缓存命中
        if ctx.sql_cache_enabled() {
            if let Some(fs) = ctx.stage_cache().try_load(&fp) {
                ctx.logger().info(&format!(
                    "  cache hit: cache/{}/{}",
                    fp.source_key, fp.stage_key
                ));
                ctx.store(alias.clone(), Dataset::empty());
                ctx.store_file_set(alias.clone(), fs);
                ctx.set_parent_stage_key(fp.stage_key.clone());
                return Ok(());
            }
        }

        // 确保 step 有明确的 alias，与 cached_step 内部的 take_file_set 对齐
        let mut step = step.clone();
        step.alias = Some(alias.clone());

        // 执行（可选缓存）
        if ctx.sql_cache_enabled() {
            let dir = ctx.stage_cache().prepare_dir(&fp)?;
            ctx.set_stage_work_dir(Some(dir));
            ctx.set_output_shard_prefix(Some("shard".into()));
        }

        OpRegistry::default().execute(&step, ctx)?;

        // write 算子不往 context 存 FileSet（直接写文件），跳过检索
        if step.operation == "write" {
            ctx.set_parent_stage_key(fp.stage_key.clone());
            return Ok(());
        }

        let fs = ctx
            .get_file_set(&alias)
            .cloned()
            .ok_or_else(|| PipelineError::Config(format!("{alias} produced no file set")))?;

        if ctx.sql_cache_enabled() {
            let row_count = fs.row_count().unwrap_or(0);
            ctx.stage_cache().commit(
                &fp,
                &fs,
                new_manifest(&step.operation, &fp, &parent, row_count),
            )?;
            ctx.logger().info(&format!(
                "  cache miss → cache/{}/{}",
                fp.source_key, fp.stage_key
            ));
            ctx.set_stage_work_dir(None);
            ctx.set_output_shard_prefix(None);
        }

        ctx.set_parent_stage_key(fp.stage_key.clone());
        Ok(())
    }

    fn maybe_cached<F>(
        &self,
        ctx: &mut Context,
        fp: StageFingerprint,
        parent_stage_key: &str,
        op: &str,
        run: F,
    ) -> Result<FileSet, PipelineError>
    where
        F: FnOnce(&mut Context) -> Result<FileSet, PipelineError>,
    {
        ctx.logger().progress(&format!("running: {op}"));
        if ctx.sql_cache_enabled() {
            if let Some(fs) = ctx.stage_cache().try_load(&fp) {
                ctx.logger().info(&format!(
                    "  cache hit: cache/{}/{}",
                    fp.source_key, fp.stage_key
                ));
                ctx.logger().progress(&format!("cache hit: {op}"));
                ctx.set_parent_stage_key(fp.stage_key.clone());
                return Ok(fs);
            }
        }

        if ctx.sql_cache_enabled() {
            let dir = ctx.stage_cache().prepare_dir(&fp)?;
            ctx.set_stage_work_dir(Some(dir));
            ctx.set_output_shard_prefix(Some("shard".into()));
        }

        let fs = run(ctx)?;

        if ctx.sql_cache_enabled() {
            let row_count = fs.row_count().unwrap_or(0);
            ctx.stage_cache().commit(
                &fp,
                &fs,
                new_manifest(op, &fp, parent_stage_key, row_count),
            )?;
            ctx.logger().info(&format!(
                "  cache miss → cache/{}/{}",
                fp.source_key, fp.stage_key
            ));
            ctx.set_stage_work_dir(None);
            ctx.set_output_shard_prefix(None);
            ctx.set_parent_stage_key(fp.stage_key.clone());
            return ctx
                .stage_cache()
                .try_load(&fp)
                .ok_or_else(|| PipelineError::Config("cache commit succeeded but reload failed".into()));
        }

        ctx.set_stage_work_dir(None);
        ctx.set_output_shard_prefix(None);
        ctx.set_parent_stage_key(fp.stage_key.clone());
        Ok(fs)
    }

    fn cached_step(
        &self,
        ctx: &mut Context,
        fp: StageFingerprint,
        parent_stage_key: &str,
        op: &str,
        alias: &str,
        step: &Step,
    ) -> Result<FileSet, PipelineError> {
        self.maybe_cached(ctx, fp, parent_stage_key, op, |ctx| {
            OpRegistry::default().execute(step, ctx)?;
            Self::take_file_set(ctx, alias)
        })
    }

    fn take_file_set(ctx: &Context, alias: &str) -> Result<FileSet, PipelineError> {
        ctx.get_file_set(alias)
            .cloned()
            .ok_or_else(|| PipelineError::Config(format!("{alias} produced no file set")))
    }

    fn source_key(ctx: &Context) -> Result<String, PipelineError> {
        ctx.source_key()
            .map(|s| s.to_string())
            .ok_or_else(|| PipelineError::Config("missing source_key".into()))
    }

    fn parent_key(ctx: &Context) -> Result<String, PipelineError> {
        ctx.parent_stage_key()
            .map(|s| s.to_string())
            .ok_or_else(|| PipelineError::Config("missing parent_stage_key".into()))
    }
}

fn make_source(
    path: &str,
    source_type: &str,
    csv_options: Option<&CsvScanOptions>,
    glob_columns: Option<&GlobColumnsSpec>,
) -> SourceDef {
    let (has_header, separator, column_names) = match csv_options {
        Some(o) => (o.has_header, o.separator.clone(), o.column_names.clone()),
        None => (true, ",".into(), None),
    };
    SourceDef {
        source_type: source_type.into(),
        path: path.into(),
        has_header,
        separator,
        schema: None,
        schema_ref: None,
        column_names,
        remote: None,
        remote_path: None,
        glob: path.contains('*') || path.contains('?'),
        align_columns: false,
        compression: None,
        path_columns: None,
        glob_columns: glob_columns.cloned(),
    }
}

#[allow(dead_code)]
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
