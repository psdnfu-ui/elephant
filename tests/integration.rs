//! 集成测试（Arrow 版本）- 精简版

#[cfg(test)]
mod tests {
    use std::path::Path;
    use std::sync::atomic::{AtomicU64, Ordering};

    use arrow::datatypes::DataType;
    use elephant_common::types;
    use elephant_config::CliRunArgs;
    use elephant_executor::executor;

    static TEST_COUNTER: AtomicU64 = AtomicU64::new(0);

    fn run_yaml(file: &str) {
        let path = Path::new(file);
        assert!(path.exists(), "流水线文件不存在: {}", file);
        let n = TEST_COUNTER.fetch_add(1, Ordering::Relaxed);
        let workspace = format!("/tmp/elephant_test_{n}_{}", std::process::id());
        executor::run_pipeline(path, &CliRunArgs {
            assume_yes: true,
            workspace: Some(workspace),
            ..CliRunArgs::default()
        }).unwrap();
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
    #[test] fn test_pipeline_collect_thread_tuning() { run_yaml("tests/pipelines/collect_thread_tuning.yaml"); }

    // ── shard 分片测试 ──
    #[test] fn test_shard_read_filter_write() { run_yaml("tests/pipelines/shard_read_filter_write.yaml"); }
    #[test] fn test_shard_filter_sort_dedup() { run_yaml("tests/pipelines/shard_filter_sort_dedup.yaml"); }
    #[test] fn test_shard_collect_re_shard() { run_yaml("tests/pipelines/shard_collect_re_shard.yaml"); }
    #[test] fn test_shard_cast_rename_sample() { run_yaml("tests/pipelines/shard_cast_rename_sample.yaml"); }
    #[test] fn test_shard_full_pipeline() { run_yaml("tests/pipelines/shard_full_pipeline.yaml"); }

    // ── transform 测试 ──
    #[test] fn test_transform_regex_extract() { run_yaml("tests/pipelines/transform_regex_extract.yaml"); }
    #[test] fn test_transform_output_columns() { run_yaml("tests/pipelines/transform_output_columns.yaml"); }
    #[test] fn test_transform_pipeline() { run_yaml("tests/pipelines/transform_pipeline.yaml"); }
    #[test] fn test_transform_if_else() { run_yaml("tests/pipelines/transform_if_else.yaml"); }
    #[test] fn test_transform_explode() { run_yaml("tests/pipelines/transform_explode.yaml"); }
    #[test] fn test_transform_thread_tuning() { run_yaml("tests/pipelines/transform_thread_tuning.yaml"); }
    #[test] fn test_transform_multi_shard() { run_yaml("tests/pipelines/transform_multi_shard.yaml"); }
    #[test] fn test_transform_bad_column() {
        let path = Path::new("tests/pipelines/transform_bad_column.yaml");
        assert!(path.exists());
        let n = TEST_COUNTER.fetch_add(1, Ordering::Relaxed);
        let workspace = format!("/tmp/elephant_test_{n}_{}", std::process::id());
        let err = executor::run_pipeline(path, &CliRunArgs {
            assume_yes: true,
            workspace: Some(workspace),
            ..CliRunArgs::default()
        }).unwrap_err();
        assert!(
            err.to_string().contains("不存在"),
            "expected missing column error, got: {err}"
        );
    }
    #[test] fn test_transform_single_parallel() { run_yaml("tests/pipelines/transform_single_parallel.yaml"); }

    // ── read 优化测试 ──
    #[test] fn test_read_align_columns() { run_yaml("tests/pipelines/read_align_columns.yaml"); }
    #[test] fn test_read_path_columns() { run_yaml("tests/pipelines/read_path_columns.yaml"); }
    #[test] fn test_read_thread_tuning() { run_yaml("tests/pipelines/read_thread_tuning.yaml"); }
    #[test] fn test_read_multi_file_parallel() { run_yaml("tests/pipelines/read_multi_file_parallel.yaml"); }
    #[test] fn test_read_single_large_csv() { run_yaml("tests/pipelines/read_single_large_csv.yaml"); }
    #[test] fn test_read_compressed() { run_yaml("tests/pipelines/read_compressed.yaml"); }
    #[test] fn test_read_schema_infer() { run_yaml("tests/pipelines/read_schema_infer.yaml"); }
    #[test] fn test_read_auto_infer() { run_yaml("tests/pipelines/read_auto_infer.yaml"); }
    #[test] fn test_read_single_parallel() { run_yaml("tests/pipelines/read_single_parallel.yaml"); }
    #[test] fn test_read_parquet() { run_yaml("tests/pipelines/read_parquet.yaml"); }

    // ── shard_map 九算子 ──
    #[test] fn test_sort_thread_tuning() { run_yaml("tests/pipelines/sort_thread_tuning.yaml"); }
    #[test] fn test_fill_null_basic() { run_yaml("tests/pipelines/fill_null_basic.yaml"); }
    #[test] fn test_with_columns_basic() { run_yaml("tests/pipelines/with_columns_basic.yaml"); }
    #[test] fn test_read_transform_collect_sort() { run_yaml("tests/pipelines/read_transform_collect_sort.yaml"); }

    // ── group_by / group_apply ──
    #[test] fn test_group_by_collect() { run_yaml("tests/pipelines/group_by_collect.yaml"); }
    #[test] fn test_group_apply_basic() { run_yaml("tests/pipelines/group_apply_basic.yaml"); }
    #[test] fn test_group_apply_parallel() { run_yaml("tests/pipelines/group_apply_parallel.yaml"); }
    #[test] fn test_group_apply_source_file() { run_yaml("tests/pipelines/group_apply_source_file.yaml"); }
    #[test] fn test_group_apply_on_error_skip() { run_yaml("tests/pipelines/group_apply_on_error_skip.yaml"); }

    // ── join ──
    #[test] fn test_join_inner_basic() { run_yaml("tests/pipelines/join_inner_basic.yaml"); }
    #[test] fn test_join_left_broadcast() { run_yaml("tests/pipelines/join_left_broadcast.yaml"); }
    #[test] fn test_join_co_located() { run_yaml("tests/pipelines/join_co_located.yaml"); }
    #[test] fn test_join_thread_tuning() { run_yaml("tests/pipelines/join_thread_tuning.yaml"); }
}
