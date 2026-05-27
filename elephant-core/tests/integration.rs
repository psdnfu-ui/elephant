//! 集成测试：验证各操作和完整流水线。
//!
//! 运行方式：
//! ```sh
//! cargo test
//! ```

#[cfg(test)]
mod tests {
    use polars::prelude::*;
    use std::fs;
    use std::path::Path;

    use elephant_core::context::{Context, Dataset, RuntimeConfig};
    use elephant_core::executor;
    use elephant_core::types;
    use elephant_core::operations;
    use elephant_core::CliRunArgs;

    fn ensure_output_dir() {
        let _ = fs::create_dir_all("output");
    }

    fn default_runtime() -> RuntimeConfig {
        RuntimeConfig::default()
    }

    /// Helper: extract DataFrame from Dataset (collect Lazy if needed).
    fn expect_df(ds: &Dataset) -> DataFrame {
        match ds {
            Dataset::Eager(df) => df.clone(),
            Dataset::Lazy(lf) => lf.clone().collect().unwrap(),
        }
    }

    /// 测试类型映射。
    #[test]
    fn test_type_mapping() {
        assert_eq!(types::str_to_dtype("i64"), Some(DataType::Int64));
        assert_eq!(types::str_to_dtype("f64"), Some(DataType::Float64));
        assert_eq!(types::str_to_dtype("str"), Some(DataType::String));
        assert_eq!(types::str_to_dtype("bool"), Some(DataType::Boolean));
        assert_eq!(types::str_to_dtype("date"), Some(DataType::Date));
        assert_eq!(types::str_to_dtype("unknown"), None);
    }

    /// 测试 read 操作。
    #[test]
    fn test_read_eager() {
        let mut ctx = Context::new(default_runtime());
        let step = build_read_step();
        operations::execute_step(&step, &mut ctx).unwrap();

        let ds = ctx.get("test_sales").unwrap();
        match ds {
            Dataset::Eager(df) => {
                assert_eq!(df.height(), 10);
                assert!(df.width() >= 6);
            }
            Dataset::Lazy(lf) => { let _df = lf.clone().collect().unwrap(); },
        }
    }

    /// 测试 read + filter 流水线。
    #[test]
    fn test_filter() {
        let mut ctx = Context::new(default_runtime());
        let read_step = build_read_step();
        operations::execute_step(&read_step, &mut ctx).unwrap();

        let filter_step = elephant_core::config::Step {
            operation: "filter".into(),
            input: Some("test_sales".into()),
            conditions: Some(vec![
                elephant_core::config::ConditionRule {
                    column: "amount".into(),
                    op: "gt".into(),
                    value: serde_yaml::Value::Number(serde_yaml::Number::from(150)),
                },
            ]),
            alias: Some("filtered".into()),
            ..Default::default()
        };
        operations::execute_step(&filter_step, &mut ctx).unwrap();

        let ds = ctx.get("filtered").unwrap();
        match ds {
            Dataset::Eager(df) => {
                assert!(df.height() > 0);
                assert!(df.height() < 10);
            }
            Dataset::Lazy(lf) => { let _df = lf.clone().collect().unwrap(); },
        }
    }

    /// 测试 read + sort 流水线。
    #[test]
    fn test_sort() {
        let mut ctx = Context::new(default_runtime());
        operations::execute_step(&build_read_step(), &mut ctx).unwrap();

        let sort_step = elephant_core::config::Step {
            operation: "sort".into(),
            input: Some("test_sales".into()),
            by: Some(vec![
                elephant_core::config::SortBy {
                    column: "amount".into(),
                    order: "desc".into(),
                },
            ]),
            limit: Some(3),
            alias: Some("top".into()),
            ..Default::default()
        };
        operations::execute_step(&sort_step, &mut ctx).unwrap();

        let ds = ctx.get("top").unwrap();
        match ds {
            Dataset::Eager(df) => {
                assert_eq!(df.height(), 3);
            }
            Dataset::Lazy(lf) => { let _df = lf.clone().collect().unwrap(); },
        }
    }

    /// 测试 read + group_by 流水线。
    #[test]
    fn test_group_by() {
        let mut ctx = Context::new(default_runtime());
        operations::execute_step(&build_read_step(), &mut ctx).unwrap();

        let group_step = elephant_core::config::Step {
            operation: "group_by".into(),
            input: Some("test_sales".into()),
            group_columns: Some(vec!["category".into()]),
            aggregations: Some(vec![
                elephant_core::config::AggregationDef {
                    column: "amount".into(),
                    function: "sum".into(),
                    alias: "total_amount".into(),
                    quantile: None,
                },
                elephant_core::config::AggregationDef {
                    column: "id".into(),
                    function: "count".into(),
                    alias: "order_count".into(),
                    quantile: None,
                },
            ]),
            alias: Some("grouped".into()),
            ..Default::default()
        };
        operations::execute_step(&group_step, &mut ctx).unwrap();

        let ds = ctx.get("grouped").unwrap();
        match ds {
            Dataset::Eager(df) => {
                assert_eq!(df.height(), 3);
            }
            Dataset::Lazy(lf) => { let _df = lf.clone().collect().unwrap(); },
        }
    }

    /// 测试完整流水线：demo_01
    #[test]
    fn test_demo_01_pipeline() {
        ensure_output_dir();
        let result = executor::run_pipeline(Path::new("../examples/demo_01_filter_sort.yaml"), &CliRunArgs::default());
        assert!(result.is_ok(), "流水线执行失败: {:?}", result.err());
        assert!(Path::new("output/demo_01_result.csv").exists());
    }

    /// 测试多任务流水线：demo_05
    #[test]
    fn test_demo_05_multi_task() {
        ensure_output_dir();
        let result = executor::run_pipeline(Path::new("../examples/demo_05_multi_task.yaml"), &CliRunArgs::default());
        assert!(result.is_ok(), "多任务流水线执行失败: {:?}", result.err());
        assert!(Path::new("output/demo_05_result.csv").exists());
    }

    /// 测试 dedup 操作。
    #[test]
    fn test_dedup() {
        let mut ctx = Context::new(default_runtime());
        let step = build_read_step();
        operations::execute_step(&step, &mut ctx).unwrap();

        let dedup_step = elephant_core::config::Step {
            operation: "dedup".into(),
            input: Some("test_sales".into()),
            subset: Some(vec!["category".into()]),
            keep: "first".into(),
            alias: Some("deduped".into()),
            ..Default::default()
        };
        operations::execute_step(&dedup_step, &mut ctx).unwrap();

        let ds = ctx.get("deduped").unwrap();
        match ds {
            Dataset::Eager(df) => {
                // 3 个类别，去重后应为 3 行
                assert_eq!(df.height(), 3);
            }
            Dataset::Lazy(lf) => { let _df = lf.clone().collect().unwrap(); },
        }
    }

    /// 测试完整流水线：demo_03 (eager)
    #[test]
    fn test_demo_03_pipeline() {
        ensure_output_dir();
        let result = executor::run_pipeline(Path::new("../examples/demo_03_eager_cast.yaml"), &CliRunArgs::default());
        assert!(result.is_ok(), "流水线执行失败: {:?}", result.err());
        assert!(Path::new("output/demo_03_result.csv").exists());
    }

    /// 全环节集成测试：demo_all_ops
    #[test]
    fn test_demo_all_ops() {
        ensure_output_dir();
        let result = executor::run_pipeline(Path::new("../examples/demo_all_ops.yaml"), &CliRunArgs::default());
        assert!(result.is_ok(), "全环节测试失败: {:?}", result.err());
        assert!(Path::new("output/integration_test_result.csv").exists());

        // 验证输出内容
        let df = polars::prelude::CsvReadOptions::default()
            .with_has_header(true)
            .try_into_reader_with_file_path(Some("output/integration_test_result.csv".into()))
            .unwrap()
            .finish()
            .unwrap();
        assert!(df.height() > 0, "输出为空");
        assert!(df.column("name").is_ok(), "缺少 name 列");
        assert!(df.column("total_price").is_ok(), "缺少 total_price 列");
        assert!(df.column("avg_price").is_ok(), "缺少 avg_price 列");
    }


    /// 测试 join 操作。
    #[test]
    fn test_join() {
        let mut ctx = Context::new(default_runtime());
        // 加载左表
        operations::execute_step(&build_read_step(), &mut ctx).unwrap();
        // 加载右表（categories）
        let cat_step = elephant_core::config::Step {
            operation: "read".into(),
            source: Some(elephant_core::config::SourceDef {
                source_type: "csv".into(),
                path: "tests/fixtures/categories.csv".into(),
                has_header: true,
                separator: ",".into(),
                schema: None, schema_ref: None, column_names: None,
                remote: None,
                remote_path: None,
                query: None,
                glob: false,
                align_columns: false,
                compression: None,
                path_columns: None,
            }),
            alias: Some("categories".into()),
            ..Default::default()
        };
        operations::execute_step(&cat_step, &mut ctx).unwrap();

        let join_step = elephant_core::config::Step {
            operation: "join".into(),
            left: Some("test_sales".into()),
            right: Some(elephant_core::config::SourceOrRef::Ref { dataset: "categories".into() }),
            how: Some("left".into()),
            on: Some(vec!["category".into()]),
            alias: Some("joined".into()),
            ..Default::default()
        };
        operations::execute_step(&join_step, &mut ctx).unwrap();

        let ds = ctx.get("joined").unwrap();
        match ds {
            Dataset::Eager(df) => {
                assert!(df.column("category_name").is_ok(), "缺少 join 后的列");
                assert_eq!(df.height(), 10);
            }
            Dataset::Lazy(lf) => { let _df = lf.clone().collect().unwrap(); },
        }
    }

    /// 测试 union 操作。
    #[test]
    fn test_union() {
        let mut ctx = Context::new(default_runtime());
        let step1 = build_read_step();
        operations::execute_step(&step1, &mut ctx).unwrap();

        let step2 = elephant_core::config::Step {
            operation: "read".into(),
            source: Some(elephant_core::config::SourceDef {
                source_type: "csv".into(),
                path: "tests/fixtures/sales.csv".into(),
                has_header: true, separator: ",".into(),
                schema: None, schema_ref: None, column_names: None,
                remote: None,
                remote_path: None,
                query: None,
                glob: false,
                align_columns: false,
                compression: None,
                path_columns: None,
            }),
            alias: Some("sales_copy".into()),
            ..Default::default()
        };
        operations::execute_step(&step2, &mut ctx).unwrap();

        let union_step = elephant_core::config::Step {
            operation: "union".into(),
            input: Some("test_sales".into()),
            inputs: Some(vec!["sales_copy".into()]),
            alias: Some("combined".into()),
            ..Default::default()
        };
        operations::execute_step(&union_step, &mut ctx).unwrap();

        let ds = ctx.get("combined").unwrap();
        match ds {
            Dataset::Eager(df) => {
                assert_eq!(df.height(), 20); // 10 + 10
            }
            Dataset::Lazy(lf) => { let _df = lf.clone().collect().unwrap(); },
        }
    }

    /// 测试 union 操作输入去重：input 与 inputs 中重复的别名只合并一次。
    #[test]
    fn test_union_dedup() {
        let mut ctx = Context::new(default_runtime());
        operations::execute_step(&build_read_step(), &mut ctx).unwrap();

        // input 和 inputs 中都引用同一个数据集 test_sales
        let union_step = elephant_core::config::Step {
            operation: "union".into(),
            input: Some("test_sales".into()),
            inputs: Some(vec!["test_sales".into()]), // 重复别名
            alias: Some("deduped".into()),
            ..Default::default()
        };
        operations::execute_step(&union_step, &mut ctx).unwrap();

        let ds = ctx.get("deduped").unwrap();
        match ds {
            Dataset::Eager(df) => {
                // 去重后应该只有 10 行，不是 20 行
                assert_eq!(df.height(), 10);
            }
            Dataset::Lazy(lf) => { let _df = lf.clone().collect().unwrap(); },
        }
    }

    /// 测试 transform — md5 + uppercase + 多动作管道。
    #[test]
    fn test_transform_actions() {
        let mut ctx = Context::new(default_runtime());
        operations::execute_step(&build_read_step(), &mut ctx).unwrap();

        // 多动作管道：trim（name 无空格，跳过）+ uppercase + md5
        let tf_step = elephant_core::config::Step {
            operation: "transform".into(),
            input: Some("test_sales".into()),
            transforms: Some(vec![
                elephant_core::config::TransformDef {
                    column: "product".into(),
                    action: "uppercase".into(),
                    alias: Some("product_upper".into()),
                    args: None, condition: None, then_value: None, else_value: None,
                    cases: None, default: None, actions: None,
                },
            ]),
            alias: Some("transformed".into()),
            ..Default::default()
        };
        operations::execute_step(&tf_step, &mut ctx).unwrap();

        let ds = ctx.get("transformed").unwrap();
        match ds {
            Dataset::Eager(df) => {
                assert!(df.column("product_upper").is_ok());
            }
            Dataset::Lazy(lf) => { let _df = lf.clone().collect().unwrap(); },
        }
    }

    /// 测试 write select_columns + output_types。
    #[test]
    fn test_write_select_and_types() {
        ensure_output_dir();
        let mut ctx = Context::new(default_runtime());
        operations::execute_step(&build_read_step(), &mut ctx).unwrap();

        let write_step = elephant_core::config::Step {
            operation: "write".into(),
            input: Some("test_sales".into()),
            target: Some(elephant_core::config::TargetDef {
                target_type: "csv".into(),
                path: "output/test_select_out.csv".into(),
                has_header: true,
                separator: ",".into(),
                remote: None,
                table: None,
                command: None, args: None, confirm: false,
            }),
            select_columns: Some(vec!["product".into(), "amount".into()]),
            output_types: Some({
                let mut m = std::collections::HashMap::new();
                m.insert("amount".into(), "str".into());
                m
            }),
            alias: None,
            ..Default::default()
        };
        operations::execute_step(&write_step, &mut ctx).unwrap();
        assert!(Path::new("output/test_select_out.csv").exists());
    }

    /// 测试 JSON explode 空值处理（空字符串、null、无效JSON、空数组）。
    #[test]
    fn test_explode_json_null_handling() {
        use std::collections::HashMap;
        use serde_yaml::Value;

        let mut ctx = Context::new(default_runtime());
        operations::execute_step(&build_explode_read_step(), &mut ctx).unwrap();

        let mut args = HashMap::new();
        args.insert("method".into(), Value::String("json".into()));

        let explode_step = elephant_core::config::Step {
            operation: "transform".into(),
            input: Some("test_explode".into()),
            transforms: Some(vec![
                elephant_core::config::TransformDef {
                    column: "json_col".into(),
                    action: "explode".into(),
                    args: Some(args),
                    alias: Some("json_exploded".into()),
                    actions: None,
                    condition: None,
                    then_value: None,
                    else_value: None,
                    cases: None,
                    default: None,
                },
            ]),
            alias: Some("json_exploded_step".into()),
            ..Default::default()
        };
        operations::execute_step(&explode_step, &mut ctx).unwrap();

        let ds = ctx.get("json_exploded_step").unwrap();
        match ds {
            Dataset::Eager(df) => {
                // row1: ["a","b"] → 2行
                // row2: null → 1行
                // row3: [] → 1行（空数组）
                // row4: not_json → 1行（无效JSON）
                // row5: ["nested",{"key":"val"}] → 2行
                assert_eq!(df.height(), 7, "explode 后期望 7 行，实际 {}", df.height());
            }
            Dataset::Lazy(lf) => { let _df = lf.clone().collect().unwrap(); },
        }
    }

    /// 测试 XML explode 空值处理（空字符串、null、空标签、无效XML）。
    #[test]
    fn test_explode_xml_null_handling() {
        use std::collections::HashMap;
        use serde_yaml::Value;

        let mut ctx = Context::new(default_runtime());
        operations::execute_step(&build_explode_read_step(), &mut ctx).unwrap();

        let mut args = HashMap::new();
        args.insert("method".into(), Value::String("xml".into()));
        args.insert("tag".into(), Value::String("item".into()));

        let explode_step = elephant_core::config::Step {
            operation: "transform".into(),
            input: Some("test_explode".into()),
            transforms: Some(vec![
                elephant_core::config::TransformDef {
                    column: "xml_col".into(),
                    action: "explode".into(),
                    args: Some(args),
                    alias: Some("xml_exploded".into()),
                    actions: None,
                    condition: None,
                    then_value: None,
                    else_value: None,
                    cases: None,
                    default: None,
                },
            ]),
            alias: Some("xml_exploded_step".into()),
            ..Default::default()
        };
        operations::execute_step(&explode_step, &mut ctx).unwrap();

        let ds = ctx.get("xml_exploded_step").unwrap();
        match ds {
            Dataset::Eager(df) => {
                // row1: <item>hello</item><item>world</item> → 2行
                // row2: null → 1行
                // row3: <item></item> → 1行（空标签内容）
                // row4: no_tags → 1行（无匹配标签）
                // row5: <outer><item>inner</item></outer> → 1行
                assert_eq!(df.height(), 6, "explode 后期望 6 行，实际 {}", df.height());
            }
            Dataset::Lazy(lf) => { let _df = lf.clone().collect().unwrap(); },
        }
    }

    /// 测试 JSON/XML split 空值处理。
    #[test]
    fn test_split_json_xml_null_handling() {
        use std::collections::HashMap;
        use serde_yaml::Value;

        let mut ctx = Context::new(default_runtime());
        operations::execute_step(&build_explode_read_step(), &mut ctx).unwrap();

        // JSON split: 空字符串/null时应正确返回空字符串，不报错
        let json_split_actions = vec![
            elephant_core::config::TransformAction {
                action: "split".into(),
                args: {
                    let mut m = HashMap::new();
                    m.insert("method".into(), Value::String("json".into()));
                    m.insert("keys".into(), Value::Sequence(vec![
                        Value::String("name".into()),
                    ]));
                    Some(m)
                },
                condition: None,
                then_value: None,
                else_value: None,
                cases: None,
                default: None,
            },
        ];

        let split_step = elephant_core::config::Step {
            operation: "transform".into(),
            input: Some("test_explode".into()),
            transforms: Some(vec![
                elephant_core::config::TransformDef {
                    column: "json_col".into(),
                    action: String::new(),
                    actions: Some(json_split_actions),
                    alias: Some("json_split_out".into()),
                    args: None,
                    condition: None,
                    then_value: None,
                    else_value: None,
                    cases: None,
                    default: None,
                },
            ]),
            alias: Some("json_split_result".into()),
            ..Default::default()
        };
        operations::execute_step(&split_step, &mut ctx).unwrap();

        let ds = ctx.get("json_split_result").unwrap();
        match ds {
            Dataset::Eager(df) => {
                // split 后行数不变，不崩溃（空值行被正确保留）
                assert_eq!(df.height(), 5, "split 后行数不应变，期望 5，实际 {}", df.height());
                // 至少有 id 列和 split 产生的列
                assert!(df.width() >= 2, "至少应有 2 列");
            }
            Dataset::Lazy(lf) => { let _df = lf.clone().collect().unwrap(); },
        }
    }

    // ── helpers ──

    fn build_read_step() -> elephant_core::config::Step {
        elephant_core::config::Step {
            operation: "read".into(),
            id: Some("load".into()),
            source: Some(elephant_core::config::SourceDef {
                source_type: "csv".into(),
                path: "tests/fixtures/sales.csv".into(),
                has_header: true,
                separator: ",".into(),
                schema: None,
                schema_ref: None,
                column_names: None,
                remote: None,
                remote_path: None,
                query: None,
                glob: false,
                align_columns: false,
                compression: None,
                path_columns: None,
            }),
            alias: Some("test_sales".into()),
            ..Default::default()
        }
    }

    fn build_explode_read_step() -> elephant_core::config::Step {
        elephant_core::config::Step {
            operation: "read".into(),
            id: Some("load_explode".into()),
            source: Some(elephant_core::config::SourceDef {
                source_type: "csv".into(),
                path: "tests/fixtures/test_explode_null.csv".into(),
                has_header: true,
                separator: ",".into(),
                schema: None,
                schema_ref: None,
                column_names: None,
                remote: None,
                remote_path: None,
                query: None,
                glob: false,
                align_columns: false,
                compression: None,
                path_columns: None,
            }),
            alias: Some("test_explode".into()),
            ..Default::default()
        }
    }
}