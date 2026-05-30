//! 源文件收集：ReadContext 与 storage 源解析委托。

use std::path::{Path, PathBuf};

use elephant_common::error::PipelineError;
use elephant_config::config::{
    DatasetDef, PathColumnsConfig, SchemaDef, SourceDef, Step,
};
use elephant_context::ExecutionContext;
use elephant_storage::source_resolver;

/// read 阶段收集的源配置。
#[derive(Debug, Clone)]
pub struct ReadContext {
    pub files: Vec<PathBuf>,
    pub has_header: bool,
    pub delimiter: u8,
    pub column_names: Option<Vec<String>>,
    pub align_columns: bool,
    pub path_columns: Option<PathColumnsConfig>,
    pub schema_inline: Option<SchemaDef>,
    pub schema_ref: Option<String>,
    pub source_type: String,
}

impl ReadContext {
    pub fn from_step(step: &Step, ctx: &dyn ExecutionContext, temp_dir: &Path) -> Result<Self, PipelineError> {
        if let Some(ref source) = step.source {
            Self::from_source(source, ctx, temp_dir)
        } else if let Some(ref dn) = step.dataset {
            let def = ctx.get_dataset_def(dn)?;
            Self::from_dataset(def, ctx, temp_dir)
        } else {
            Ok(Self {
                files: vec![],
                has_header: true,
                delimiter: b',',
                column_names: None,
                align_columns: false,
                path_columns: None,
                schema_inline: None,
                schema_ref: None,
                source_type: "csv".into(),
            })
        }
    }

    fn from_source(source: &SourceDef, _ctx: &dyn ExecutionContext, temp_dir: &Path) -> Result<Self, PipelineError> {
        let files = source_resolver::resolve_source_files(source, temp_dir)?;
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
            path_columns: source.path_columns.clone(),
            schema_inline: source.schema.clone(),
            schema_ref: source.schema_ref.clone(),
            source_type: source.source_type.clone(),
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
        };
        Self::from_source(&pseudo, ctx, temp_dir)
    }
}
