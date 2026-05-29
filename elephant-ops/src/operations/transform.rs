//! transform — 列变换，支持 11 种动作。
//!
//! 支持单动作模式和多动作管道模式（actions 按序执行）。
//!
//! 动作列表：
//!   md5, sha256        — 哈希
//!   uppercase, lowercase — 大小写
//!   trim               — 去空格
//!   replace            — 正则替换 (args: pattern, replacement)
//!   substring          — 子串 (args: start, end)
//!   concat             — 拼接多列 (args: columns[], separator)
//!   format             — 模板替换 (args: template)
//!   split              — 按分隔符拆分 (args: delimiter, index)
//!   explode            — 按分隔符拆分为多行 (args: delimiter)

use std::collections::HashMap;
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use regex::Regex;

use elephant_common::error::PipelineError;
use elephant_config::config::{Step, TransformAction, TransformDef};
use elephant_context::{Context, Dataset};

use crate::operations::common::{get_batches, resolve_alias};
use crate::operations::Operation;

pub struct TransformOp;

impl Operation for TransformOp {
    fn name(&self) -> &'static str { "transform" }

    fn execute(&self, step: &Step, ctx: &mut Context) -> Result<(), PipelineError> {
        let alias = resolve_alias(step, "transformed");
        let transforms = step.transforms.as_deref().unwrap_or(&[]);

        if transforms.is_empty() {
            let input = ctx.resolve_input(step.input.as_deref())?;
            ctx.store(alias, Dataset::Batches(get_batches(input).to_vec()));
            return Ok(());
        }

        // 预编译所有 transform 的 regex
        let compiled = compile_transforms(transforms)?;

        let input_name = step.input.as_deref().unwrap_or("");
        let n_threads = ctx.runtime_config().n_threads.unwrap_or(0);

        // clone FileSet 避免借用冲突（需要在处理期间可变借用 ctx）
        let input_fs = ctx.get_file_set(input_name).cloned();
        if let Some(fs) = input_fs {
            // ── FileSet 路径：流式处理，逐 shard 读 → 处理 → 写盘 → 释放内存 ──
            let t = ctx.step_temp_dir("transform");
            let out_fs = fs.par_process_streaming(
                |batch| apply_transforms(batch, &compiled),
                &t,
                "transform",
                n_threads,
            )?;

            // 加载结果用于 Dataset 兼容
            let all_batches = out_fs.par_read().unwrap_or_else(|_| vec![]);
            ctx.store(alias.clone(), Dataset::Batches(all_batches));

            // 清理输入 shard（非 resume 模式才清理，resume 需要保留供恢复）
            if !ctx.runtime_config().resume {
                fs.cleanup_files();
            }
            ctx.store_file_set(alias.clone(), out_fs);
        } else {
            // ── 非 FileSet 路径（小数据 / 单 batch）：直接处理 ──
            let input = ctx.resolve_input(step.input.as_deref())?;
            let result: Vec<RecordBatch> = get_batches(input).iter()
                .map(|b| apply_transforms(b, &compiled))
                .collect::<Result<Vec<_>, _>>()?;
            ctx.store(alias.clone(), Dataset::Batches(result.clone()));

            if !result.is_empty() {
                let sz = crate::operations::common::shard_rows(ctx);
                let mb = crate::operations::common::shard_bytes(ctx);
                let t = ctx.step_temp_dir("transform");
                let out_fs = elephant_common::FileSet::write_shards_sized(&result, sz, mb, &t, "transform", 0)?;
                ctx.store_file_set(alias, out_fs);
            }
        }
        Ok(())
    }
}

// ════════════════════════════════════════════════════════════
//  预编译结构
// ════════════════════════════════════════════════════════════

/// 预编译后的单个 transform。
struct CompiledTransform {
    column: String,
    alias: Option<String>,
    actions: Vec<CompiledAction>,
}

enum CompiledAction {
    Md5,
    Sha256,
    Uppercase,
    Lowercase,
    Trim,
    Replace { pattern: Regex, replacement: String },
    Substring { start: isize, end: Option<isize> },
    Concat { columns: Vec<String>, separator: String },
    Format { template: String },
    Split { delimiter: String, index: Option<usize> },
    Explode { delimiter: String },
}

fn compile_transforms(defs: &[TransformDef]) -> Result<Vec<CompiledTransform>, PipelineError> {
    defs.iter().map(compile_one).collect()
}

fn compile_one(def: &TransformDef) -> Result<CompiledTransform, PipelineError> {
    let actions = if let Some(ref acts) = def.actions {
        // 多动作管道模式
        compile_actions(acts)?
    } else if !def.action.is_empty() {
        // 单动作模式：构造一个 TransformAction 并编译
        let ta = TransformAction {
            action: def.action.clone(),
            args: def.args.clone(),
            condition: def.condition.clone(),
            then_value: def.then_value.clone(),
            else_value: def.else_value.clone(),
            cases: def.cases.clone(),
            default: def.default.clone(),
        };
        compile_actions(&[ta])?
    } else {
        return Err(PipelineError::Config("transform 缺少 action 或 actions".into()));
    };

    Ok(CompiledTransform {
        column: def.column.clone(),
        alias: def.alias.clone(),
        actions,
    })
}

fn compile_actions(acts: &[TransformAction]) -> Result<Vec<CompiledAction>, PipelineError> {
    acts.iter().map(compile_action).collect()
}

fn compile_action(a: &TransformAction) -> Result<CompiledAction, PipelineError> {
    let args = a.args.as_ref();
    match a.action.as_str() {
        "md5"       => Ok(CompiledAction::Md5),
        "sha256"    => Ok(CompiledAction::Sha256),
        "uppercase" => Ok(CompiledAction::Uppercase),
        "lowercase" => Ok(CompiledAction::Lowercase),
        "trim"      => Ok(CompiledAction::Trim),
        "replace" => {
            let pattern = get_str_arg(args, "pattern")?;
            let replacement = get_str_arg(args, "replacement").unwrap_or("");
            let re = Regex::new(pattern)
                .map_err(|e| PipelineError::Config(format!("replace pattern 无效: {e}")))?;
            Ok(CompiledAction::Replace { pattern: re, replacement: replacement.to_string() })
        }
        "substring" => {
            let start: isize = get_usize_arg(args, "start").map(|v| v as isize).unwrap_or(0);
            let end: Option<isize> = get_usize_arg(args, "end").map(|v| v as isize).ok();
            Ok(CompiledAction::Substring { start, end })
        }
        "concat" => {
            let columns: Vec<String> = get_list_arg(args, "columns")?;
            let separator = get_str_arg(args, "separator").unwrap_or("").to_string();
            Ok(CompiledAction::Concat { columns, separator })
        }
        "format" => {
            let template = get_str_arg(args, "template")?.to_string();
            Ok(CompiledAction::Format { template })
        }
        "split" => {
            let delimiter = get_str_arg(args, "delimiter")?.to_string();
            let index = get_usize_arg(args, "index").ok();
            Ok(CompiledAction::Split { delimiter, index })
        }
        "explode" => {
            let delimiter = get_str_arg(args, "delimiter")?.to_string();
            Ok(CompiledAction::Explode { delimiter })
        }
        other => Err(PipelineError::Config(format!("未知 transform 动作: {other}"))),
    }
}

// ════════════════════════════════════════════════════════════
//  参数提取辅助
// ════════════════════════════════════════════════════════════

fn get_str_arg<'a>(args: Option<&'a HashMap<String, serde_yaml::Value>>, key: &str) -> Result<&'a str, PipelineError> {
    args.and_then(|m| m.get(key))
        .and_then(|v| v.as_str())
        .ok_or_else(|| PipelineError::Config(format!("transform 缺少参数: {key}")))
}

fn get_usize_arg(args: Option<&HashMap<String, serde_yaml::Value>>, key: &str) -> Result<usize, PipelineError> {
    args.and_then(|m| m.get(key))
        .and_then(|v| v.as_u64().map(|n| n as usize))
        .ok_or_else(|| PipelineError::Config(format!("transform 缺少数值参数: {key}")))
}

fn get_list_arg(args: Option<&HashMap<String, serde_yaml::Value>>, key: &str) -> Result<Vec<String>, PipelineError> {
    args.and_then(|m| m.get(key))
        .and_then(|v| v.as_sequence())
        .map(|seq| seq.iter().filter_map(|v| v.as_str().map(|s| s.to_string())).collect())
        .ok_or_else(|| PipelineError::Config(format!("transform 缺少列表参数: {key}")))
}

// ════════════════════════════════════════════════════════════
//  批量应用
// ════════════════════════════════════════════════════════════

fn apply_transforms(
    batch: &RecordBatch,
    compiled: &[CompiledTransform],
) -> Result<RecordBatch, PipelineError> {
    let mut batch = batch.clone();
    // 收集 explode 的 transform（需要最后处理，因为会改变行数）
    let mut explode_idx: Option<(usize, &CompiledTransform)> = None;

    for (i, ct) in compiled.iter().enumerate() {
        if ct.actions.iter().any(|a| matches!(a, CompiledAction::Explode { .. })) {
            explode_idx = Some((i, ct));
            continue;
        }
        batch = apply_one_transform(&batch, ct)?;
    }

    // 处理 explode
    if let Some((_, ct)) = explode_idx {
        batch = apply_one_transform_with_explode(&batch, ct)?;
    }

    Ok(batch)
}

fn apply_one_transform(
    batch: &RecordBatch,
    ct: &CompiledTransform,
) -> Result<RecordBatch, PipelineError> {
    let schema = batch.schema();
    let col_idx = schema.index_of(&ct.column)
        .map_err(|_| PipelineError::Config(format!("列 '{}' 不存在", ct.column)))?;

    // 提取列值
    let arr = batch.column(col_idx);
    let string_arr = arr.as_any().downcast_ref::<StringArray>()
        .ok_or_else(|| PipelineError::Config(format!("列 '{}' 不是字符串类型", ct.column)))?;

    // 构建上下文（包含所有列，供 concat/format 引用）
    let ctx = BatchContext { batch };

    // 应用动作管道
    let result: Vec<Option<String>> = (0..string_arr.len())
        .map(|row| {
            let mut val = if string_arr.is_null(row) {
                None
            } else {
                Some(string_arr.value(row).to_string())
            };

            for action in &ct.actions {
                val = apply_action(action, &val, row, &ctx);
            }
            val
        })
        .collect();

    let new_arr: StringArray = result.iter()
        .map(|opt| opt.as_deref())
        .collect();
    let new_arr: ArrayRef = Arc::new(new_arr);

    // 构建新 schema + columns
    let out_col_name = ct.alias.as_deref().unwrap_or(&ct.column);
    let new_field = Field::new(out_col_name, DataType::Utf8, true);

    let mut new_fields: Vec<Field> = Vec::with_capacity(schema.fields().len() + 1);
    let mut new_cols: Vec<ArrayRef> = Vec::with_capacity(schema.fields().len() + 1);

    let mut replaced = false;
    for (i, field) in schema.fields().iter().enumerate() {
        if field.name() == out_col_name {
            new_fields.push(new_field.clone());
            new_cols.push(new_arr.clone());
            replaced = true;
        } else {
            new_fields.push(field.as_ref().clone());
            new_cols.push(batch.column(i).clone());
        }
    }

    if !replaced {
        new_fields.push(new_field);
        new_cols.push(new_arr);
    }

    let new_schema = Arc::new(Schema::new(new_fields));
    Ok(RecordBatch::try_new(new_schema, new_cols)?)
}

/// 单个行的上下文。
struct BatchContext<'a> {
    batch: &'a RecordBatch,
}

// ════════════════════════════════════════════════════════════
//  动作执行
// ════════════════════════════════════════════════════════════

fn apply_action(
    action: &CompiledAction,
    val: &Option<String>,
    row: usize,
    ctx: &BatchContext,
) -> Option<String> {
    let s = val.as_deref()?;
    match action {
        CompiledAction::Md5 => {
            let hash = md5::compute(s.as_bytes());
            Some(format!("{hash:x}"))
        }
        CompiledAction::Sha256 => {
            use sha2::Digest;
            let hash = sha2::Sha256::digest(s.as_bytes());
            Some(format!("{hash:x}"))
        }
        CompiledAction::Uppercase => Some(s.to_uppercase()),
        CompiledAction::Lowercase => Some(s.to_lowercase()),
        CompiledAction::Trim => Some(s.trim().to_string()),
        CompiledAction::Replace { pattern, replacement } => {
            Some(pattern.replace_all(s, replacement.as_str()).into_owned())
        }
        CompiledAction::Substring { start, end } => {
            let chars: Vec<char> = s.chars().collect();
            let len = chars.len() as isize;
            let s_idx = if *start < 0 { (len + start).max(0) } else { (*start).min(len) } as usize;
            let e_idx = match end {
                Some(e) if *e < 0 => ((len + e).max(0) as usize).min(chars.len()),
                Some(e) => (*e as usize).min(chars.len()),
                None => chars.len(),
            };
            if s_idx >= e_idx { return Some(String::new()); }
            Some(chars[s_idx..e_idx].iter().collect())
        }
        CompiledAction::Concat { columns, separator } => {
            let parts: Vec<String> = columns.iter()
                .filter_map(|col| get_column_value(ctx.batch, col, row))
                .collect();
            Some(parts.join(separator))
        }
        CompiledAction::Format { template } => {
            let mut result = template.clone();
            // 替换 {column_name} 占位符
            for field in ctx.batch.schema().fields() {
                let placeholder = format!("{{{}}}", field.name());
                let col_val = get_column_value(ctx.batch, field.name(), row)
                    .unwrap_or_default();
                result = result.replace(&placeholder, &col_val);
            }
            Some(result)
        }
        CompiledAction::Split { delimiter, index } => {
            let parts: Vec<&str> = s.split(delimiter).collect();
            match index {
                Some(i) => parts.get(*i).map(|p| p.to_string()),
                None => Some(parts.first().map(|p| p.to_string()).unwrap_or_default()),
            }
        }
        CompiledAction::Explode { delimiter: _ } => {
            // explode 在 apply_one_transform 外层通过行扩展处理
            // 这里只返回原值占位，实际 explode 由 apply_one_transform_with_explode 处理
            Some(s.to_string())
        }
    }
}

fn get_column_value(batch: &RecordBatch, col_name: &str, row: usize) -> Option<String> {
    let idx = batch.schema().index_of(col_name).ok()?;
    let arr = batch.column(idx);
    let str_arr = arr.as_any().downcast_ref::<StringArray>()?;
    if str_arr.is_null(row) { None } else { Some(str_arr.value(row).to_string()) }
}

// ════════════════════════════════════════════════════════════
//  Explode 特殊处理
// ════════════════════════════════════════════════════════════

fn apply_one_transform_with_explode(
    batch: &RecordBatch,
    ct: &CompiledTransform,
) -> Result<RecordBatch, PipelineError> {
    let schema = batch.schema();
    let col_idx = schema.index_of(&ct.column)
        .map_err(|_| PipelineError::Config(format!("列 '{}' 不存在", ct.column)))?;

    let arr = batch.column(col_idx);
    let string_arr = arr.as_any().downcast_ref::<StringArray>()
        .ok_or_else(|| PipelineError::Config(format!("列 '{}' 不是字符串类型", ct.column)))?;

    // 先收集非 explode 动作链
    let pre_actions: Vec<&CompiledAction> = ct.actions.iter()
        .filter(|a| !matches!(a, CompiledAction::Explode { .. }))
        .collect();
    let explode_action = ct.actions.iter()
        .find(|a| matches!(a, CompiledAction::Explode { .. }));

    let ctx = BatchContext { batch };
    let delimiter = match explode_action {
        Some(CompiledAction::Explode { delimiter }) => delimiter.as_str(),
        _ => return apply_one_transform(batch, ct), // fallback
    };

    // 对每行：先执行 pre_actions，再 explode
    let mut exploded_vals: Vec<Option<String>> = Vec::new();
    let mut row_map: Vec<usize> = Vec::new(); // exploded row → original row

    for row in 0..string_arr.len() {
        let mut val = if string_arr.is_null(row) {
            None
        } else {
            Some(string_arr.value(row).to_string())
        };

        for action in &pre_actions {
            val = apply_action(action, &val, row, &ctx);
        }

        match val {
            Some(ref s) => {
                let parts: Vec<&str> = s.split(delimiter).collect();
                if parts.is_empty() {
                    exploded_vals.push(None);
                    row_map.push(row);
                } else {
                    for part in parts {
                        exploded_vals.push(Some(part.to_string()));
                        row_map.push(row);
                    }
                }
            }
            None => {
                exploded_vals.push(None);
                row_map.push(row);
            }
        }
    }

    // 构建新的 batch：每列按 row_map 扩展
    let new_arr: StringArray = exploded_vals.iter()
        .map(|opt| opt.as_deref())
        .collect();
    let new_arr: ArrayRef = Arc::new(new_arr);

    let out_col_name = ct.alias.as_deref().unwrap_or(&ct.column);
    let new_field = Field::new(out_col_name, DataType::Utf8, true);

    let mut new_fields: Vec<Field> = Vec::with_capacity(schema.fields().len() + 1);
    let mut new_cols: Vec<ArrayRef> = Vec::with_capacity(schema.fields().len() + 1);
    let mut replaced = false;

    for (i, field) in schema.fields().iter().enumerate() {
        if field.name() == out_col_name {
            new_fields.push(new_field.clone());
            new_cols.push(new_arr.clone());
            replaced = true;
        } else {
            // 其他列按 row_map 扩展
            let src_arr = batch.column(i);
            let expanded = expand_array_by_map(src_arr.as_ref(), &row_map);
            new_fields.push(field.as_ref().clone());
            new_cols.push(expanded);
        }
    }

    if !replaced {
        new_fields.push(new_field);
        new_cols.push(new_arr);
    }

    let new_schema = Arc::new(Schema::new(new_fields));
    Ok(RecordBatch::try_new(new_schema, new_cols)?)
}

/// 按 row_map 扩展 StringArray（或其他类型数组）。
fn expand_array_by_map(arr: &dyn Array, row_map: &[usize]) -> ArrayRef {
    if let Some(sa) = arr.as_any().downcast_ref::<StringArray>() {
        let expanded: StringArray = row_map.iter()
            .map(|&r| if sa.is_null(r) { None } else { Some(sa.value(r)) })
            .collect();
        Arc::new(expanded)
    } else {
        // fallback: 空字符串
        let new_arr: StringArray = row_map.iter()
            .map(|&r| if arr.is_null(r) { None } else { Some("") })
            .collect();
        Arc::new(new_arr)
    }
}
