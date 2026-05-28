//! 集成测试（Arrow 版本）：验证各操作和完整流水线。

#[cfg(test)]
mod tests {
    use std::fs;
    use std::path::Path;

    use arrow::datatypes::DataType;


    use elephant_common::types;
    use elephant_config::CliRunArgs;
    use elephant_context::{Context, Dataset, RuntimeConfig};
    use elephant_executor::executor;
    use elephant_ops::operations;

    fn resolve_df(ds: &Dataset) -> &[RecordBatch] {
        ds.batches()
    }


        &resolve_df(ds)[0]
    }

    fn ensure_output_dir() {
        let _ = fs::create_dir_all("output");
    }

    fn default_runtime() -> RuntimeConfig {
        RuntimeConfig::default()
    }

    // ── helpers ──

    fn build_read_step() -> elephant_config::config::Step {
        elephant_config::config::Step {
            operation: "read".into(),
            id: Some("load".into()),
            source: Some(elephant_config::config::SourceDef {
                source_type: "csv".into(),
                path: "tests/fixtures/sales.csv".into(),
                has_header: true,
                separator: ",".into(),
                schema: None,
                schema_ref: None,
                column_names: None,
                remote: None,
                
                query: None,
                remote_path: None,
                glob: false,
                align_columns: false,
                compression: None,
                path_columns: None,
            }),
            dataset: None,
            input: None,
            alias: Some("test_sales".into()),
            description: None,
            columns: None,
            input_columns: None,
            output_columns: None,
            output_types: None,
            shard_by: None,
            ..Default::default()
        }
    }

    /// 测试类型映射。
    #[test]
    fn test_type_mapping() {
        assert_eq!(types::str_to_dtype("i64"), Some(DataType::Int64));
        assert_eq!(types::str_to_dtype("f64"), Some(DataType::Float64));
        assert_eq!(types::str_to_dtype("str"), Some(DataType::Utf8));
        assert_eq!(types::str_to_dtype("bool"), Some(DataType::Boolean));
        assert_eq!(types::str_to_dtype("date"), Some(DataType::Date32));
        assert_eq!(types::str_to_dtype("unknown"), None);
    }

    /// 测试 read 操作。
    #[test]
    fn test_read_eager() {
        let mut ctx = Context::new(default_runtime());
        let step = build_read_step();
        operations::execute_step(&step, &mut ctx).unwrap();

        let ds = ctx.get("test_sales").unwrap();

        assert_eq!(batch.num_rows(), 10);
        assert!(batch.num_columns() >= 6);
    }

    /// 测试 read + filter 流水线。
    #[test]
    fn test_filter() {
        let mut ctx = Context::new(default_runtime());
        operations::execute_step(&build_read_step(), &mut ctx).unwrap();

        let filter_step = elephant_config::config::Step {
            operation: "filter".into(),
            input: Some("test_sales".into()),
            conditions: Some(vec![
                elephant_config::config::ConditionRule {
                    column: "amount".into(),
                    op: "gt".into(),
                    value: serde_yaml::Value::Number(serde_yaml::Number::from(100)),
                },
            ]),
            logic: None,
            alias: Some("filtered".into()),
            ..Default::default()
        };
        operations::execute_step(&filter_step, &mut ctx).unwrap();

        let ds = ctx.get("filtered").unwrap();
        // 验证过滤后的行数 ≤ 原始行数

    }

    /// 测试 read + sort 流水线。
    #[test]
    fn test_sort() {
        let mut ctx = Context::new(default_runtime());
        operations::execute_step(&build_read_step(), &mut ctx).unwrap();

        let sort_step = elephant_config::config::Step {
            operation: "sort".into(),
            input: Some("test_sales".into()),
            by: Some(vec![
                elephant_config::config::SortBy {
                    column: "amount".into(),
                    order: "desc".into(),
                },
            ]),
            alias: Some("sorted".into()),
            ..Default::default()
        };
        operations::execute_step(&sort_step, &mut ctx).unwrap();

        let ds = ctx.get("sorted").unwrap();

    }

    /// 测试 read + dedup。
    #[test]
    fn test_dedup() {
        let mut ctx = Context::new(default_runtime());
        operations::execute_step(&build_read_step(), &mut ctx).unwrap();

        let dedup_step = elephant_config::config::Step {
            operation: "dedup".into(),
            input: Some("test_sales".into()),
            subset: Some(vec!["category".into()]),
            alias: Some("deduped".into()),
            ..Default::default()
        };
        operations::execute_step(&dedup_step, &mut ctx).unwrap();

        let ds = ctx.get("deduped").unwrap();

    }

    /// 测试 union 操作。
    #[test]
    fn test_union() {
        let mut ctx = Context::new(default_runtime());
        operations::execute_step(&build_read_step(), &mut ctx).unwrap();

        let union_step = elephant_config::config::Step {
            operation: "union".into(),
            input: Some("test_sales".into()),
            inputs: Some(vec!["test_sales".into()]),
            alias: Some("unioned".into()),
            ..Default::default()
        };
        operations::execute_step(&union_step, &mut ctx).unwrap();

        let ds = ctx.get("unioned").unwrap();

    }

    /// 测试 union + dedup 组合。
    #[test]
    fn test_union_dedup() {
        let mut ctx = Context::new(default_runtime());
        operations::execute_step(&build_read_step(), &mut ctx).unwrap();

        let union_step = elephant_config::config::Step {
            operation: "union".into(),
            input: Some("test_sales".into()),
            inputs: Some(vec!["test_sales".into()]),
            alias: Some("unioned".into()),
            ..Default::default()
        };
        operations::execute_step(&union_step, &mut ctx).unwrap();

        let dedup_step = elephant_config::config::Step {
            operation: "dedup".into(),
            input: Some("unioned".into()),
            subset: Some(vec!["id".into()]),
            alias: Some("deduped".into()),
            ..Default::default()
        };
        operations::execute_step(&dedup_step, &mut ctx).unwrap();

        let ds = ctx.get("deduped").unwrap();

    }

    /// 测试 group_by 操作（存根，透传）。
    #[test]
    fn test_group_by() {
        let mut ctx = Context::new(default_runtime());
        operations::execute_step(&build_read_step(), &mut ctx).unwrap();

        let gb_step = elephant_config::config::Step {
            operation: "group_by".into(),
            input: Some("test_sales".into()),
            group_columns: Some(vec!["category".into()]),
            aggregations: Some(vec![
                elephant_config::config::AggregationDef {
                    column: "amount".into(),
                    function: "sum".into(),
                    alias: "total".into(),
                    quantile: None,
                },
            ]),
            alias: Some("grouped".into()),
            ..Default::default()
        };
        operations::execute_step(&gb_step, &mut ctx).unwrap();
        // 存根透传，验证不崩溃
    }

    /// 测试 join 操作。
    #[test]
    fn test_join() {
        let mut ctx = Context::new(default_runtime());
        operations::execute_step(&build_read_step(), &mut ctx).unwrap();

        let join_step = elephant_config::config::Step {
            operation: "join".into(),
            input: Some("test_sales".into()),
            how: Some("inner".into()),
            on: Some(vec!["category".into()]),
            right: Some(elephant_config::config::SourceOrRef::Ref {
                dataset: "test_sales".into(),
            }),
            suffix: Some("_right".into()),
            alias: Some("joined".into()),
            ..Default::default()
        };
        operations::execute_step(&join_step, &mut ctx).unwrap();
        // 存根透传
    }

    /// 测试 transform 操作。
    #[test]
    fn test_transform_actions() {
        let mut ctx = Context::new(default_runtime());
        operations::execute_step(&build_read_step(), &mut ctx).unwrap();

        let tf_step = elephant_config::config::Step {
            operation: "transform".into(),
            input: Some("test_sales".into()),
            transforms: Some(vec![
                elephant_config::config::TransformDef {
                    column: "product".into(),
                    action: "uppercase".into(),
                    actions: None,
                    cases: None,
                    default: None,
                    args: None,
                    alias: None,
                    condition: None,
                    then_value: None,
                    else_value: None,
                },
            ]),
            alias: Some("transformed".into()),
            ..Default::default()
        };
        operations::execute_step(&tf_step, &mut ctx).unwrap();
        // 存根透传
    }

    /// 测试 write_select_and_types。
    #[test]
    fn test_write_select_and_types() {
        ensure_output_dir();
        let mut ctx = Context::new(default_runtime());
        operations::execute_step(&build_read_step(), &mut ctx).unwrap();

        let write_step = elephant_config::config::Step {
            operation: "write".into(),
            input: Some("test_sales".into()),
            target: Some(elephant_config::config::TargetDef {
                target_type: "csv".into(),
                path: "output/test_select_out.csv".into(),
                has_header: true,
                remote: None,
                
                table: None,
                command: None,
                args: None,
                separator: ",".into(),
                confirm: false,
            }),
            alias: Some("written".into()),
            ..Default::default()
        };
        operations::execute_step(&write_step, &mut ctx).unwrap();
        assert!(Path::new("output/test_select_out.csv").exists());
    }

    /// run_pipeline 辅助函数。
    fn run_yaml(file: &str) {
        let cli_args = CliRunArgs::default();
        let path = Path::new(file);
        assert!(path.exists(), "流水线文件不存在: {}", file);
        executor::run_pipeline(path, &cli_args).unwrap();
    }

    /// 测试 filter 流水线 — employees 数据。
    #[test]
    fn test_pipeline_filter() {
        run_yaml("tests/pipelines/filter.yaml");
        let out = Path::new("output/test_filter_out.csv");
        assert!(out.exists());
    }

    /// 测试 sort 流水线 — employees 数据。
    #[test]
    fn test_pipeline_sort() {
        run_yaml("tests/pipelines/sort.yaml");
        assert!(Path::new("output/test_sort_out.csv").exists());
    }

    /// 测试 dedup 流水线 — 按姓名去重。
    #[test]
    fn test_pipeline_dedup() {
        run_yaml("tests/pipelines/dedup.yaml");
        assert!(Path::new("output/test_dedup_out.csv").exists());
    }

    /// 测试 filter + sort 组合 — orders 数据。
    #[test]
    fn test_pipeline_filter_sort() {
        run_yaml("tests/pipelines/filter_sort.yaml");
        assert!(Path::new("output/test_filter_sort_out.csv").exists());
    }

    /// 测试多条件 filter — products 数据。
    #[test]
    fn test_pipeline_filter_product() {
        run_yaml("tests/pipelines/filter_product.yaml");
        assert!(Path::new("output/test_filter_product_out.csv").exists());
    }

    /// 测试 sort limit — orders 数据。
    #[test]
    fn test_pipeline_sort_orders() {
        run_yaml("tests/pipelines/sort_limit.yaml");
        assert!(Path::new("output/test_sort_orders_out.csv").exists());
    }

    // ═══════════════════════════════════════════════
    //  read 算子全场景测试
    // ═══════════════════════════════════════════════

    /// read 基础 — CSV with header。
    #[test]
    fn test_pipeline_read_basic() {
        run_yaml("tests/pipelines/read_basic.yaml");
        assert!(Path::new("output/test_read_basic.csv").exists());
    }

    /// read 无表头 — column_names 指定。
    #[test]
    fn test_pipeline_read_no_header() {
        run_yaml("tests/pipelines/read_no_header.yaml");
        assert!(Path::new("output/test_read_no_header.csv").exists());
    }

    /// read 管道分隔符 — separator: "|"。
    #[test]
    fn test_pipeline_read_pipe_sep() {
        run_yaml("tests/pipelines/read_pipe_sep.yaml");
        assert!(Path::new("output/test_read_pipe_sep.csv").exists());
    }

    /// read dataset — 预声明数据集引用。
    #[test]
    fn test_pipeline_read_dataset() {
        run_yaml("tests/pipelines/read_dataset.yaml");
        assert!(Path::new("output/test_read_dataset.csv").exists());
    }

    /// read schema_ref — 全局 schema 引用。
    #[test]
    fn test_pipeline_read_schema() {
        run_yaml("tests/pipelines/read_schema.yaml");
        assert!(Path::new("output/test_read_schema.csv").exists());
    }

    // ═══════════════════════════════════════════════
    //  write 算子全场景测试
    // ═══════════════════════════════════════════════

    /// write 列裁剪 — input_columns。
    #[test]
    fn test_pipeline_write_columns() {
        run_yaml("tests/pipelines/write_columns.yaml");
        assert!(Path::new("output/test_write_columns.csv").exists());
    }

    /// write 类型指定 — output_types。
    #[test]
    fn test_pipeline_write_types() {
        run_yaml("tests/pipelines/write_types.yaml");
        assert!(Path::new("output/test_write_types.csv").exists());
    }

    // ═══════════════════════════════════════════════
    //  collect / union 全场景测试
    // ═══════════════════════════════════════════════

    /// collect 跨文件合并。
    #[test]
    fn test_pipeline_collect_merge() {
        run_yaml("tests/pipelines/collect_merge.yaml");
        assert!(Path::new("output/test_collect_merged.csv").exists());
    }

    // ═══════════════════════════════════════════════
    //  组合流水线全场景测试
    // ═══════════════════════════════════════════════

    /// 全链路 — read → filter → sort → write。
    #[test]
    fn test_pipeline_full() {
        run_yaml("tests/pipelines/pipeline_full.yaml");
        assert!(Path::new("output/test_pipeline_full.csv").exists());
    }

    /// 多数据源 — read×2 → union → dedup → sort → write。
    #[test]
    fn test_pipeline_multi_source() {
        run_yaml("tests/pipelines/multi_source.yaml");
        assert!(Path::new("output/test_multi_source.csv").exists());
    }

    /// rename 列重命名。
    #[test]
    fn test_pipeline_rename() {
        run_yaml("tests/pipelines/rename.yaml");
        assert!(Path::new("output/test_rename.csv").exists());
    }

    // ═══════════════════════════════════════════════
    //  collect 算子全场景测试
    // ═══════════════════════════════════════════════

    /// collect 基础 — 单数据集。
    #[test]
    fn test_pipeline_collect_basic() {
        run_yaml("tests/pipelines/collect_basic.yaml");
        assert!(Path::new("output/test_collect_basic.csv").exists());
    }

    /// collect 多源 — read×2 → union → collect。
    #[test]
    fn test_pipeline_collect_multi() {
        run_yaml("tests/pipelines/collect_multi.yaml");
        assert!(Path::new("output/test_collect_multi.csv").exists());
    }

    /// collect → sort 组合。
    #[test]
    fn test_pipeline_collect_dedup_sort() {
        run_yaml("tests/pipelines/collect_dedup_sort.yaml");
        assert!(Path::new("output/test_collect_dedup_sort.csv").exists());
    }
}
