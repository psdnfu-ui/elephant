//! 源文件收集：ReadContext 与 storage 源解析委托。

use std::path::{Path, PathBuf};

use regex::Regex;

use elephant_common::error::PipelineError;
use elephant_common::config::{
    DatasetDef, GlobColumnsSpec, PathColumnsConfig, SchemaDef, SourceDef, Step,
};
use crate::runtime::ExecutionContext;

use super::remote;

/// 预编译的路径列提取规则。
#[derive(Clone)]
pub struct CompiledPathExtract {
    pub name: String,
    pub re: Regex,
    pub group: usize,
}

/// 预编译 path_columns 配置。
#[derive(Clone)]
pub struct CompiledPathColumns {
    pub add_source_file: bool,
    pub add_source_path: bool,
    pub extract: Vec<CompiledPathExtract>,
}

impl CompiledPathColumns {
    pub fn from_config(cfg: &PathColumnsConfig) -> Result<Self, PipelineError> {
        let extract = if let Some(ref rules) = cfg.extract {
            rules
                .iter()
                .map(|r| {
                    Regex::new(&r.regex)
                        .map(|re| CompiledPathExtract {
                            name: r.name.clone(),
                            re,
                            group: r.group,
                        })
                        .map_err(|e| PipelineError::Config(format!("无效 regex '{}': {e}", r.regex)))
                })
                .collect::<Result<Vec<_>, PipelineError>>()?
        } else {
            vec![]
        };
        Ok(Self {
            add_source_file: cfg.add_source_file,
            add_source_path: cfg.add_source_path,
            extract,
        })
    }
}

/// read 阶段收集的源配置。
#[derive(Clone)]
pub struct ReadContext {
    pub files: Vec<PathBuf>,
    pub has_header: bool,
    pub delimiter: u8,
    pub column_names: Option<Vec<String>>,
    pub align_columns: bool,
    pub path_columns: Option<PathColumnsConfig>,
    pub compiled_path_columns: Option<CompiledPathColumns>,
    pub schema_inline: Option<SchemaDef>,
    pub schema_ref: Option<String>,
    pub source_type: String,
    pub input_columns: Option<Vec<String>>,
    pub glob_pattern: Option<String>,
    pub glob_columns: Option<GlobColumnsSpec>,
}

impl ReadContext {
    pub fn from_step(step: &Step, ctx: &dyn ExecutionContext, temp_dir: &Path) -> Result<Self, PipelineError> {
        let mut rc = if let Some(ref source) = step.source {
            Self::from_source(source, ctx, temp_dir)?
        } else if let Some(ref dn) = step.dataset {
            let def = ctx.get_dataset_def(dn)?;
            Self::from_dataset(def, ctx, temp_dir)?
        } else {
            Self {
                files: vec![],
                has_header: true,
                delimiter: b',',
                column_names: None,
                align_columns: false,
                path_columns: None,
                compiled_path_columns: None,
                schema_inline: None,
                schema_ref: None,
                source_type: "csv".into(),
                input_columns: None,
                glob_pattern: None,
                glob_columns: None,
            }
        };
        rc.input_columns = step.input_columns.clone();
        Ok(rc)
    }

    fn from_source(source: &SourceDef, _ctx: &dyn ExecutionContext, temp_dir: &Path) -> Result<Self, PipelineError> {
        let files = remote::resolve_read_files(source, temp_dir)?;
        let path_columns = source.path_columns.clone();
        let compiled_path_columns = path_columns
            .as_ref()
            .map(CompiledPathColumns::from_config)
            .transpose()?;
        let glob_columns = source.glob_columns.clone();
        let glob_pattern = if glob_columns.is_some() {
            Some(source.path.clone())
        } else {
            None
        };
        Ok(Self {
            files,
            has_header: source.has_header,
            delimiter: if source.separator.is_empty() {
                b','
            } else {
                source.separator.as_bytes()[0]
            },
            column_names: source.column_names.clone(),
            align_columns: source.align_columns,
            path_columns,
            compiled_path_columns,
            schema_inline: source.schema.clone(),
            schema_ref: source.schema_ref.clone(),
            source_type: source.source_type.clone(),
            input_columns: None,
            glob_pattern,
            glob_columns,
        })
    }

    fn from_dataset(def: &DatasetDef, ctx: &dyn ExecutionContext, temp_dir: &Path) -> Result<Self, PipelineError> {
        let pseudo = SourceDef {
            source_type: def.source_type.clone(),
            path: def.path.clone(),
            has_header: def.has_header,
            separator: def.separator.clone(),
            schema: def.schema_inline.clone(),
            schema_ref: def.schema.clone(),
            column_names: def.column_names.clone(),
            remote: None,
            remote_path: None,
            glob: def.glob,
            align_columns: def.align_columns,
            compression: def.compression.clone(),
            path_columns: def.path_columns.clone(),
            glob_columns: None,
        };
        Self::from_source(&pseudo, ctx, temp_dir)
    }
}
