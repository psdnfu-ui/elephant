//! 集成测试（Arrow 版本）- 精简版

#[cfg(test)]
mod tests {
    use std::path::Path;
    use arrow::datatypes::DataType;
    use arrow::record_batch::RecordBatch;
    use elephant_common::types;
    use elephant_config::CliRunArgs;
    use elephant_context::{Context, Dataset, RuntimeConfig};
    use elephant_executor::executor;
    use elephant_ops::operations;

    fn run_yaml(file: &str) {
        let path = Path::new(file);
        assert!(path.exists(), "流水线文件不存在: {}", file);
        executor::run_pipeline(path, &CliRunArgs::default()).unwrap();
    }

    #[test] fn test_type_mapping() {
        assert_eq!(types::str_to_dtype("i64"), Some(DataType::Int64));
        assert_eq!(types::str_to_dtype("str"), Some(DataType::Utf8));
        assert_eq!(types::str_to_dtype("unknown"), None);
    }
    #[test] fn test_pipeline_filter() { run_yaml("tests/pipelines/filter.yaml"); }
    #[test] fn test_pipeline_sort() { run_yaml("tests/pipelines/sort.yaml"); }
    #[test] fn test_pipeline_dedup() { run_yaml("tests/pipelines/dedup.yaml"); }
    #[test] fn test_pipeline_filter_sort() { run_yaml("tests/pipelines/filter_sort.yaml"); }
    #[test] fn test_pipeline_filter_product() { run_yaml("tests/pipelines/filter_product.yaml"); }
    #[test] fn test_pipeline_sort_orders() { run_yaml("tests/pipelines/sort_limit.yaml"); }
    #[test] fn test_pipeline_read_basic() { run_yaml("tests/pipelines/read_basic.yaml"); }
    #[test] fn test_pipeline_read_no_header() { run_yaml("tests/pipelines/read_no_header.yaml"); }
    #[test] fn test_pipeline_read_pipe_sep() { run_yaml("tests/pipelines/read_pipe_sep.yaml"); }
    #[test] fn test_pipeline_read_dataset() { run_yaml("tests/pipelines/read_dataset.yaml"); }
    #[test] fn test_pipeline_read_schema() { run_yaml("tests/pipelines/read_schema.yaml"); }
    #[test] fn test_pipeline_write_columns() { run_yaml("tests/pipelines/write_columns.yaml"); }
    #[test] fn test_pipeline_write_types() { run_yaml("tests/pipelines/write_types.yaml"); }
    #[test] fn test_pipeline_collect_merge() { run_yaml("tests/pipelines/collect_merge.yaml"); }
    #[test] fn test_pipeline_full() { run_yaml("tests/pipelines/pipeline_full.yaml"); }
    #[test] fn test_pipeline_multi_source() { run_yaml("tests/pipelines/multi_source.yaml"); }
    #[test] fn test_pipeline_rename() { run_yaml("tests/pipelines/rename.yaml"); }
    #[test] fn test_pipeline_collect_basic() { run_yaml("tests/pipelines/collect_basic.yaml"); }
    #[test] fn test_pipeline_collect_multi() { run_yaml("tests/pipelines/collect_multi.yaml"); }
    #[test] fn test_pipeline_collect_dedup_sort() { run_yaml("tests/pipelines/collect_dedup_sort.yaml"); }

    // ── shard 分片测试 ──
    #[test] fn test_shard_read_filter_write() { run_yaml("tests/pipelines/shard_read_filter_write.yaml"); }
    #[test] fn test_shard_filter_sort_dedup() { run_yaml("tests/pipelines/shard_filter_sort_dedup.yaml"); }
    #[test] fn test_shard_collect_re_shard() { run_yaml("tests/pipelines/shard_collect_re_shard.yaml"); }
    #[test] fn test_shard_cast_rename_sample() { run_yaml("tests/pipelines/shard_cast_rename_sample.yaml"); }
    #[test] fn test_shard_full_pipeline() { run_yaml("tests/pipelines/shard_full_pipeline.yaml"); }
}
