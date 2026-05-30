//! 预执行规则检查（R01–R11）。

use elephant_config::config::Step;

use super::graph::{PipelineGraph, StepNode};
use super::propagate::AliasMeta;
use super::report::{IssueLevel, ValidationIssue};

pub fn apply_rules(
    graph: &PipelineGraph,
    metas: &[AliasMeta],
) -> Vec<ValidationIssue> {
    let mut issues = Vec::new();

    for node in &graph.nodes {
        let op = node.step.operation.as_str();
        let input_idx = graph.input_meta_index(&node.input);
        let input_meta = input_idx.map(|i| &metas[i]);

        structural_errors(node, &mut issues);
        match op {
            "sort" | "dedup" | "join" | "group_by" => {
                key_op_rules(graph, node, input_meta, op, metas, &mut issues);
            }
            "group_apply" => group_apply_rules(node, input_meta, &mut issues),
            "sample" => sample_rules(node, input_meta, &mut issues),
            "write" => write_rules(graph, node, metas, &mut issues),
            _ => {}
        }
    }

    issues
}

fn structural_errors(node: &StepNode, issues: &mut Vec<ValidationIssue>) {
    let op = node.step.operation.as_str();
    let step_label = step_label(node);

    if let Some(ref input) = node.input {
        if !input.is_empty() && !is_join_side_input(node) {
            // input existence checked after alias map built — done in key_op via graph
        }
    }

    match op {
        "read" if node.step.source.is_none() && node.step.dataset.is_none() => {
            issues.push(ValidationIssue {
                level: IssueLevel::Error,
                code: "E01".into(),
                scope: node.scope.clone(),
                step_index: node.index,
                operation: op.to_string(),
                message: format!("{step_label}: read 缺少 source 或 dataset"),
                hint: Some("添加 source: { type: csv, path: ... }".into()),
            });
        }
        "write" if node.step.target.is_none() => {
            issues.push(ValidationIssue {
                level: IssueLevel::Error,
                code: "E02".into(),
                scope: node.scope.clone(),
                step_index: node.index,
                operation: op.to_string(),
                message: format!("{step_label}: write 缺少 target"),
                hint: None,
            });
        }
        "group_by" if node.step.group_columns.is_none() => {
            issues.push(ValidationIssue {
                level: IssueLevel::Error,
                code: "E03".into(),
                scope: node.scope.clone(),
                step_index: node.index,
                operation: op.to_string(),
                message: format!("{step_label}: group_by 缺少 group_columns"),
                hint: None,
            });
        }
        "join" => {
            let how = node.step.how.as_deref().unwrap_or("inner");
            if matches!(how, "outer" | "cross") {
                issues.push(ValidationIssue {
                    level: IssueLevel::Error,
                    code: "R11".into(),
                    scope: node.scope.clone(),
                    step_index: node.index,
                    operation: op.to_string(),
                    message: format!("{step_label}: join how='{how}' 尚未支持"),
                    hint: Some("使用 inner 或 left".into()),
                });
            }
            if node.step.on.as_ref().is_none_or(|v| v.is_empty()) {
                issues.push(ValidationIssue {
                    level: IssueLevel::Error,
                    code: "E04".into(),
                    scope: node.scope.clone(),
                    step_index: node.index,
                    operation: op.to_string(),
                    message: format!("{step_label}: join 缺少 on 列"),
                    hint: None,
                });
            }
        }
        _ => {}
    }
}

fn key_op_rules(
    graph: &PipelineGraph,
    node: &StepNode,
    input_meta: Option<&AliasMeta>,
    op: &str,
    metas: &[AliasMeta],
    issues: &mut Vec<ValidationIssue>,
) {
    let step_label = step_label(node);

    if let Some(ref input) = node.input {
        if !input.is_empty() && !graph.aliases.contains_key(input) && !is_external_ref(input) {
            issues.push(ValidationIssue {
                level: IssueLevel::Error,
                code: "E10".into(),
                scope: node.scope.clone(),
                step_index: node.index,
                operation: op.to_string(),
                message: format!("{step_label}: 输入别名 '{input}' 不存在"),
                hint: None,
            });
            return;
        }
    }

    let required_key = required_shard_key(&node.step, op);
    let input_name = node.input.as_deref().unwrap_or("");

    if input_meta.is_some_and(|m| m.shard_key.is_none()) {
        issues.push(ValidationIssue {
            level: IssueLevel::Warning,
            code: "R01".into(),
            scope: node.scope.clone(),
            step_index: node.index,
            operation: op.to_string(),
            message: format!(
                "{step_label}: 上游 '{input_name}' 未经 collect，{op} 仅为分片内语义，全局结果可能错误"
            ),
            hint: Some(format!(
                "在 {op} 前插入 collect(shard_by={required_key:?})"
            )),
        });
    }

    if let (Some(up), Some(req)) = (input_meta, required_key.as_ref()) {
        if let Some(ref sk) = up.shard_key {
            if sk != req {
                issues.push(ValidationIssue {
                    level: IssueLevel::Warning,
                    code: "R02".into(),
                    scope: node.scope.clone(),
                    step_index: node.index,
                    operation: op.to_string(),
                    message: format!(
                        "{step_label}: shard_key {sk:?} 与所需 key 列 {req:?} 不一致"
                    ),
                    hint: Some(format!("collect(shard_by={req:?})")),
                });
            }
        }
    }

    if op == "dedup" {
        if let (Some(subset), Some(up)) = (node.step.subset.as_ref(), input_meta) {
            if let Some(ref sk) = up.shard_key {
                if sk != subset {
                    issues.push(ValidationIssue {
                        level: IssueLevel::Warning,
                        code: "R09".into(),
                        scope: node.scope.clone(),
                        step_index: node.index,
                        operation: op.to_string(),
                        message: format!(
                            "{step_label}: dedup subset {subset:?} != shard_key {sk:?}，跨分片重复键可能残留"
                        ),
                        hint: Some(format!("collect(shard_by={subset:?})")),
                    });
                }
            }
        }
    }

    if op == "join" {
        join_colocation_rules(graph, node, metas, issues);
    }
}

fn join_colocation_rules(
    graph: &PipelineGraph,
    node: &StepNode,
    metas: &[AliasMeta],
    issues: &mut Vec<ValidationIssue>,
) {
    let step_label = step_label(node);
    let join_cols = node.step.on.clone().unwrap_or_default();
    let left_name = node
        .step
        .left
        .clone()
        .or_else(|| node.input.clone())
        .unwrap_or_default();
    let right_name = resolve_join_right(node);

    let left_sk = graph
        .aliases
        .get(&left_name)
        .and_then(|&i| metas[i].shard_key.as_ref());
    let right_sk = graph
        .aliases
        .get(&right_name)
        .and_then(|&i| metas[i].shard_key.as_ref());

    let co_located = match (left_sk, right_sk) {
        (Some(l), Some(r)) => {
            l.as_slice() == join_cols.as_slice() && r.as_slice() == join_cols.as_slice()
        }
        _ => false,
    };

    if !co_located && (!left_name.is_empty() || !right_name.is_empty()) {
        issues.push(ValidationIssue {
            level: IssueLevel::Warning,
            code: "R06".into(),
            scope: node.scope.clone(),
            step_index: node.index,
            operation: "join".into(),
            message: format!(
                "{step_label}: 左右表非 co-located（shard_key/on 未对齐），将走 broadcast/分片内 join"
            ),
            hint: Some(format!(
                "对左右表分别 collect(shard_by={join_cols:?})"
            )),
        });
    }
}

fn group_apply_rules(
    node: &StepNode,
    input_meta: Option<&AliasMeta>,
    issues: &mut Vec<ValidationIssue>,
) {
    if input_meta.is_some_and(|m| m.shard_key.is_none()) {
        issues.push(ValidationIssue {
            level: IssueLevel::Warning,
            code: "R07".into(),
            scope: node.scope.clone(),
            step_index: node.index,
            operation: "group_apply".into(),
            message: format!(
                "{}: 上游未经 collect，group_apply 仅为分片内分组",
                step_label(node)
            ),
            hint: node
                .step
                .group_columns
                .as_ref()
                .map(|c| format!("collect(shard_by={c:?})")),
        });
    }
}

fn sample_rules(
    node: &StepNode,
    input_meta: Option<&AliasMeta>,
    issues: &mut Vec<ValidationIssue>,
) {
    if input_meta.is_some_and(|m| m.multi_shard && m.shard_key.is_none()) {
        issues.push(ValidationIssue {
            level: IssueLevel::Warning,
            code: "R08".into(),
            scope: node.scope.clone(),
            step_index: node.index,
            operation: "sample".into(),
            message: format!(
                "{}: 多分片输入未经 collect，sample 为分片内采样",
                step_label(node)
            ),
            hint: Some("如需全局采样，先 collect 或 union 后 collect".into()),
        });
    }
}

fn write_rules(
    graph: &PipelineGraph,
    node: &StepNode,
    metas: &[AliasMeta],
    issues: &mut Vec<ValidationIssue>,
) {
    let step_label = step_label(node);
    let input_name = node
        .input
        .clone()
        .or_else(|| {
            node.index
                .checked_sub(1)
                .and_then(|i| graph.nodes.get(i).map(|n| n.alias.clone()))
        });

    let Some(input_name) = input_name else {
        issues.push(ValidationIssue {
            level: IssueLevel::Error,
            code: "R10".into(),
            scope: node.scope.clone(),
            step_index: node.index,
            operation: "write".into(),
            message: format!("{step_label}: write 无有效输入"),
            hint: None,
        });
        return;
    };

    if !graph.aliases.contains_key(&input_name) && !is_external_ref(&input_name) {
        issues.push(ValidationIssue {
            level: IssueLevel::Error,
            code: "R10".into(),
            scope: node.scope.clone(),
            step_index: node.index,
            operation: "write".into(),
            message: format!("{step_label}: 输入别名 '{input_name}' 不存在"),
            hint: None,
        });
        return;
    }

    if let Some(&idx) = graph.aliases.get(&input_name) {
        let up = &metas[idx];

        if up.sorted_output && up.shard_key.is_none() {
            issues.push(ValidationIssue {
                level: IssueLevel::Warning,
                code: "R03".into(),
                scope: node.scope.clone(),
                step_index: node.index,
                operation: "write".into(),
                message: format!(
                    "{step_label}: sort→write 链路上游无 collect，输出仅分片内有序"
                ),
                hint: Some("在 sort 前 collect(shard_by=排序键)".into()),
            });
        }

        if up.group_meta.is_some() {
            issues.push(ValidationIssue {
                level: IssueLevel::Info,
                code: "R04".into(),
                scope: node.scope.clone(),
                step_index: node.index,
                operation: "write".into(),
                message: format!(
                    "{step_label}: group_by→write 将按 group_columns 做二次 key merge"
                ),
                hint: None,
            });
        }

        if graph.nodes.get(idx).is_some_and(|n| n.step.operation == "group_by")
            && up.group_meta.is_none()
        {
            issues.push(ValidationIssue {
                level: IssueLevel::Warning,
                code: "R05".into(),
                scope: node.scope.clone(),
                step_index: node.index,
                operation: "write".into(),
                message: format!("{step_label}: group_by→write 缺少 GroupMeta，无法二次合并"),
                hint: Some("检查 group_by 的 group_columns 与 aggregations".into()),
            });
        }
    }
}

fn required_shard_key(step: &Step, op: &str) -> Option<Vec<String>> {
    match op {
        "sort" => step
            .by
            .as_ref()
            .map(|v| v.iter().map(|s| s.column.clone()).collect()),
        "dedup" => step.subset.clone(),
        "join" => step.on.clone(),
        "group_by" => step.group_columns.clone(),
        _ => None,
    }
}

fn resolve_join_right(node: &StepNode) -> String {
    if let Some(ref r) = node.step.right {
        if let elephant_config::config::SourceOrRef::Ref { dataset } = r {
            return dataset.clone();
        }
    }
    node.step
        .inputs
        .as_ref()
        .and_then(|v| v.get(1).cloned())
        .unwrap_or_default()
}

fn step_label(node: &StepNode) -> String {
    format!("step {} {}({})", node.index + 1, node.step.operation, node.scope)
}

fn is_join_side_input(node: &StepNode) -> bool {
    node.step.operation == "join"
}

fn is_external_ref(name: &str) -> bool {
    name.contains(':') || name.starts_with("task:")
}
