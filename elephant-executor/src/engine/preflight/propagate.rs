//! 模拟 shard_key / group_meta 沿 DAG 传播。

use elephant_common::{AggMeta, GroupMeta};

use super::graph::{PipelineGraph, StepNode};

#[derive(Debug, Clone)]
pub struct AliasMeta {
    pub op: String,
    pub shard_key: Option<Vec<String>>,
    pub sorted_output: bool,
    pub group_meta: Option<GroupMeta>,
    pub multi_shard: bool,
}

pub fn propagate_graph(graph: &PipelineGraph) -> Vec<AliasMeta> {
    let mut metas: Vec<Option<AliasMeta>> = vec![None; graph.nodes.len()];

    for node in &graph.nodes {
        let input_idx = graph.input_meta_index(&node.input);
        let input_meta = input_idx.and_then(|i| metas[i].clone());

        let meta = propagate_step(&node, input_meta);
        metas[node.index] = Some(meta);
    }

    metas.into_iter().map(|m| m.unwrap_or_default()).collect()
}

impl Default for AliasMeta {
    fn default() -> Self {
        Self {
            op: String::new(),
            shard_key: None,
            sorted_output: false,
            group_meta: None,
            multi_shard: false,
        }
    }
}

fn propagate_step(node: &StepNode, input: Option<AliasMeta>) -> AliasMeta {
    let op = node.step.operation.as_str();
    let mut meta = AliasMeta {
        op: op.to_string(),
        ..Default::default()
    };

    match op {
        "read" => {
            meta.multi_shard = true;
        }
        "collect" => {
            meta.shard_key = node.step.shard_by.clone();
            meta.multi_shard = true;
        }
        "sort" => {
            if let Some(up) = input {
                meta.shard_key = up.shard_key;
                meta.multi_shard = up.multi_shard;
            }
            meta.sorted_output = true;
        }
        "group_by" => {
            if let Some(up) = input {
                meta.shard_key = up.shard_key;
                meta.multi_shard = up.multi_shard;
            }
            if let (Some(cols), Some(aggs)) = (
                node.step.group_columns.as_ref(),
                node.step.aggregations.as_ref(),
            ) {
                meta.group_meta = Some(GroupMeta {
                    group_columns: cols.clone(),
                    aggregations: aggs
                        .iter()
                        .map(|a| AggMeta {
                            column: a.column.clone(),
                            function: a.function.clone(),
                            alias: a.alias.clone(),
                        })
                        .collect(),
                });
            }
            meta.multi_shard = true;
        }
        "union" => {
            meta.multi_shard = true;
            if let Some(up) = input {
                meta.shard_key = up.shard_key;
            }
        }
        "write" => {}
        _ => {
            if let Some(up) = input {
                meta.shard_key = up.shard_key;
                meta.sorted_output = up.sorted_output;
                meta.group_meta = up.group_meta;
                meta.multi_shard = up.multi_shard;
            }
        }
    }

    meta
}
