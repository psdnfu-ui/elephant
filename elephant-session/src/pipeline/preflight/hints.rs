//! 预执行推导的运行时提示（group_by partial、write merge 模式等）。

use elephant_common::config::{PipelineHints, WriteMergeMode};

use super::graph::PipelineGraph;
use super::propagate::AliasMeta;

pub fn build_hints(graph: &PipelineGraph, metas: &[AliasMeta]) -> PipelineHints {
    let mut hints = PipelineHints::default();

    for (i, node) in graph.nodes.iter().enumerate() {
        if node.step.operation != "group_by" {
            continue;
        }
        if is_direct_write_next(graph, i) {
            hints.group_by_partial.insert(node.alias.clone());
        }
    }

    for node in &graph.nodes {
        if node.step.operation != "write" {
            continue;
        }
        let input_name = node
            .input
            .clone()
            .or_else(|| graph.nodes.get(node.index.saturating_sub(1)).map(|n| n.alias.clone()));
        let Some(input_name) = input_name else { continue };

        if hints.group_by_partial.contains(&input_name) {
            hints
                .write_merge
                .insert(input_name.clone(), WriteMergeMode::GroupKeyMerge);
            continue;
        }

        if let Some(idx) = graph.aliases.get(&input_name) {
            if metas[*idx].sorted_output {
                hints
                    .write_merge
                    .insert(input_name.clone(), WriteMergeMode::OrderedShardConcat);
            }
        }
    }

    hints
}

fn is_direct_write_next(graph: &PipelineGraph, group_idx: usize) -> bool {
    let Some(next) = graph.nodes.get(group_idx + 1) else {
        return false;
    };
    if next.step.operation != "write" {
        return false;
    }
    let expected_input = graph.nodes[group_idx].alias.clone();
    match &next.input {
        Some(inp) if !inp.is_empty() => inp == &expected_input,
        _ => true,
    }
}

pub fn merge_hints(graphs: &[PipelineGraph], all_metas: &[Vec<AliasMeta>]) -> PipelineHints {
    let mut merged = PipelineHints::default();
    for (graph, metas) in graphs.iter().zip(all_metas.iter()) {
        let h = build_hints(graph, metas);
        merged.group_by_partial.extend(h.group_by_partial);
        merged.write_merge.extend(h.write_merge);
    }
    merged
}

pub fn merge_acked_warnings(hints: &mut PipelineHints, codes: &[String]) {
    hints.acked_warnings.extend(codes.iter().cloned());
}
