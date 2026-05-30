//! 流水线预执行校验：静态 DAG + 规则表。

mod graph;
mod hints;
mod propagate;
mod report;
mod rules;

pub use graph::{build_graphs, PipelineGraph};
pub use hints::{merge_acked_warnings, merge_hints};
pub use elephant_config::hints::PipelineHints;
pub use propagate::{propagate_graph, AliasMeta};
pub use report::{handle_report, IssueLevel, ValidationIssue, ValidationReport};

use elephant_common::error::PipelineError;
use elephant_config::config::PipelineConfig;

/// 对完整 PipelineConfig 运行预执行校验。
pub fn validate_pipeline(config: &PipelineConfig) -> Result<(ValidationReport, PipelineHints), PipelineError> {
    let graphs = build_graphs(config).map_err(PipelineError::Config)?;

    let mut report = ValidationReport::default();
    let mut all_metas = Vec::new();

    for graph in &graphs {
        for node in &graph.nodes {
            if !is_known_op(&node.step.operation) {
                report.issues.push(ValidationIssue {
                    level: IssueLevel::Error,
                    code: "E00".into(),
                    scope: graph.scope.clone(),
                    step_index: node.index,
                    operation: node.step.operation.clone(),
                    message: format!("未知算子 '{}'", node.step.operation),
                    hint: None,
                });
            }
        }

        let metas = propagate_graph(graph);
        report.issues.extend(rules::apply_rules(graph, &metas));
        all_metas.push(metas);
    }

    let hints = merge_hints(&graphs, &all_metas);
    Ok((report, hints))
}

fn is_known_op(op: &str) -> bool {
    matches!(
        op,
        "read" | "write" | "filter" | "sort" | "dedup" | "join" | "union" | "collect"
            | "cast" | "rename" | "sample" | "transform" | "fill_null" | "with_columns"
            | "group_by" | "group_apply"
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use elephant_config::parse_config;

    #[test]
    fn sort_without_collect_warns() {
        let yaml = r#"
version: "1.0"
pipeline:
  - operation: read
    source: { type: csv, path: "a.csv" }
    alias: src
  - operation: sort
    input: src
    by: [{ column: x, order: asc }]
    alias: sorted
"#;
        let cfg = parse_config(yaml).unwrap();
        let (report, _) = validate_pipeline(&cfg).unwrap();
        assert!(report.has_warnings());
        assert!(report.warnings().any(|i| i.code == "R01"));
    }

    #[test]
    fn join_outer_errors() {
        let yaml = r#"
version: "1.0"
pipeline:
  - operation: read
    source: { type: csv, path: "a.csv" }
    alias: src
  - operation: join
    left: src
    right: { dataset: other }
    how: outer
    on: [id]
"#;
        let cfg = parse_config(yaml).unwrap();
        let (report, _) = validate_pipeline(&cfg).unwrap();
        assert!(report.has_errors());
    }
}
