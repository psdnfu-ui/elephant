//! 从 PipelineConfig 构建 alias 依赖图。

use std::collections::HashMap;

use elephant_config::config::{PipelineConfig, Step};

/// 单步在流水线中的位置。
#[derive(Debug, Clone)]
pub struct StepNode {
    pub scope: String,
    pub index: usize,
    pub step: Step,
    pub alias: String,
    pub input: Option<String>,
}

/// 解析后的流水线片段（主 pipeline 或 task pipeline）。
#[derive(Debug, Clone)]
pub struct PipelineGraph {
    pub scope: String,
    pub nodes: Vec<StepNode>,
    pub aliases: HashMap<String, usize>,
}

impl PipelineGraph {
    pub fn from_steps(scope: impl Into<String>, steps: &[Step]) -> Self {
        let scope = scope.into();
        let mut nodes = Vec::new();
        let mut aliases = HashMap::new();
        let mut last_alias: Option<String> = None;

        for (index, step) in steps.iter().enumerate() {
            let alias = step
                .alias
                .clone()
                .unwrap_or_else(|| default_alias(&step.operation, index));
            let input = resolve_input_name(step, last_alias.as_deref());
            aliases.insert(alias.clone(), index);
            last_alias = Some(alias.clone());
            nodes.push(StepNode {
                scope: scope.clone(),
                index,
                step: step.clone(),
                alias,
                input,
            });
        }

        Self {
            scope,
            nodes,
            aliases,
        }
    }

    pub fn input_meta_index(&self, input: &Option<String>) -> Option<usize> {
        match input {
            Some(name) if !name.is_empty() => self.aliases.get(name).copied(),
            _ => self.nodes.last().map(|n| n.index).and_then(|i| if i > 0 { Some(i - 1) } else { None }),
        }
    }
}

pub fn build_graphs(config: &PipelineConfig) -> Result<Vec<PipelineGraph>, String> {
    if !config.pipeline.is_empty()
        && config.tasks.as_ref().is_some_and(|t| !t.is_empty())
    {
        return Err("pipeline 与 tasks 不能同时非空".into());
    }

    let mut graphs = Vec::new();
    if !config.pipeline.is_empty() {
        graphs.push(PipelineGraph::from_steps("main", &config.pipeline));
    }
    if let Some(tasks) = &config.tasks {
        for task in tasks {
            if task.enable {
                graphs.push(PipelineGraph::from_steps(
                    format!("task:{}", task.name),
                    &task.pipeline,
                ));
            }
        }
    }
    Ok(graphs)
}

fn default_alias(op: &str, index: usize) -> String {
    format!("{op}_{index}")
}

fn resolve_input_name(step: &Step, last: Option<&str>) -> Option<String> {
    if let Some(ref input) = step.input {
        if input.is_empty() {
            return last.map(str::to_string);
        }
        return Some(input.clone());
    }
    match step.operation.as_str() {
        "join" => step.left.clone().or_else(|| last.map(str::to_string)),
        "union" => step
            .inputs
            .as_ref()
            .and_then(|v| v.first().cloned())
            .or_else(|| last.map(str::to_string)),
        "write" | "sort" | "dedup" | "filter" | "group_by" | "group_apply" | "collect"
        | "cast" | "rename" | "sample" | "transform" | "fill_null" | "with_columns" => {
            last.map(str::to_string)
        }
        _ => last.map(str::to_string),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use elephant_config::config::Step;

    #[test]
    fn chain_input_defaults_to_previous() {
        let steps = vec![
            Step {
                operation: "read".into(),
                alias: Some("src".into()),
                ..Step::default()
            },
            Step {
                operation: "sort".into(),
                input: Some("src".into()),
                alias: Some("sorted".into()),
                ..Step::default()
            },
        ];
        let g = PipelineGraph::from_steps("main", &steps);
        assert_eq!(g.nodes[1].input.as_deref(), Some("src"));
    }
}
