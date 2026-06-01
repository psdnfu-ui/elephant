//! SQL AST → LogicalPlan / 副作用动作。

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use elephant_common::config::{AggregationDef, ConditionRule, ExpressionDef, GlobColumnsSpec, TransformAction, TransformDef};
use elephant_common::error::PipelineError;
use sqlparser::ast::{
    DescribeAlias, Expr as SqlExpr, Function, FunctionArg, FunctionArgExpr, FunctionArguments,
    GroupByExpr, Join, JoinConstraint, JoinOperator, ObjectName, ObjectType, OneOrManyWithParens,
    Query, Select, SelectItem, SetExpr, Statement, TableFactor, TableWithJoins, Value,
};

use crate::physical::operations::write::export_format_for_path;
use crate::session::ElephantSession;
use crate::sql::catalog::SaveMode;
use crate::sql::dataframe::DataFrame;
use crate::sql::engine::{SqlResult, TableSampleSpec};
use crate::sql::plan::{CsvScanOptions, JoinType, LogicalPlan, ScanFormat};

/// CREATE TABLE OPTIONS(path=..., has_header=..., column_names=..., separator=...)。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreateTableOptions {
    pub path: String,
    pub has_header: bool,
    pub column_names: Option<Vec<String>>,
    pub separator: String,
    pub glob_columns: Option<GlobColumnsSpec>,
}

fn wrap_table_sample(plan: LogicalPlan, spec: &TableSampleSpec) -> LogicalPlan {
    LogicalPlan::Sample {
        input: Arc::new(plan),
        n: spec.n,
        fraction: spec.fraction,
        seed: None,
    }
}

pub fn plan_statement(
    session: &ElephantSession,
    stmt: Statement,
    table_sample: Option<TableSampleSpec>,
) -> Result<SqlResult, PipelineError> {
    match stmt {
        Statement::Query(q) => Ok(SqlResult::DataFrame(plan_query(session, &q, table_sample)?)),
        Statement::CreateView { name, query, .. } => {
            let table = object_name(&name)?;
            let df = plan_query(session, &query, table_sample)?;
            session.register_table(&table, df, false)?;
            Ok(SqlResult::Ok(format!("View '{table}' created")))
        }
        Statement::CreateTable(create) => {
            let table = object_name(&create.name)?;
            let persist = !create.temporary;
            let options_path = create_table_options_path(&create);
            if let Some(query) = create.query {
                let df = plan_query(session, &query, table_sample)?;
                if let Some(path) = options_path {
                    let format = export_format_for_path(&path)?;
                    let (fs, mut ctx) = session.materialize_sql_plan(df.plan())?;
                    let row_count = fs.row_count()?;
                    session.write_file_set(&fs, df.plan(), &mut ctx, &path, format)?;
                    return Ok(SqlResult::Exported {
                        name: table,
                        path,
                        format: format.to_string(),
                        row_count,
                    });
                }
                let stats = session.register_table(&table, df, persist)?;
                return Ok(SqlResult::TableCreated {
                    name: table,
                    row_count: stats.row_count,
                    columns: stats.columns,
                    source: Some("AS SELECT".into()),
                });
            }
            if let Some(path) = &create.location {
                let fmt = format_from_create(&create);
                let opts = CreateTableOptions {
                    path: path.clone(),
                    has_header: true,
                    column_names: None,
                    separator: ",".into(),
                    glob_columns: None,
                };
                let df = read_path(session, &opts, fmt)?;
                let stats = session.register_table(&table, df, persist)?;
                return Ok(SqlResult::TableCreated {
                    name: table,
                    row_count: stats.row_count,
                    columns: stats.columns,
                    source: Some(path.clone()),
                });
            }
            if let Some(opts) = parse_create_table_options(&create)? {
                let fmt = format_from_create(&create);
                let df = read_path(session, &opts, fmt)?;
                let stats = session.register_table(&table, df, persist)?;
                return Ok(SqlResult::TableCreated {
                    name: table,
                    row_count: stats.row_count,
                    columns: stats.columns,
                    source: Some(opts.path),
                });
            }
            Err(PipelineError::Config(
                "CREATE TABLE requires AS SELECT, LOCATION, or OPTIONS(path=...)".into(),
            ))
        }
        Statement::Insert(insert) => {
            let table = object_name(&insert.table_name)?;
            let source = insert
                .source
                .ok_or_else(|| PipelineError::Config("INSERT requires SELECT source".into()))?;
            let df = plan_query(session, &source, table_sample)?;
            let mode = if insert.overwrite {
                SaveMode::Overwrite
            } else {
                SaveMode::Append
            };
            session.save_as_table(&df, &table, mode)?;
            Ok(SqlResult::Ok(format!("Inserted into table '{table}'")))
        }
        Statement::ShowTables { .. } => {
            let tables = session.catalog().list_tables("default")?;
            Ok(SqlResult::Tables(tables))
        }
        Statement::ExplainTable {
            table_name,
            describe_alias: DescribeAlias::Describe | DescribeAlias::Desc,
            ..
        } => {
            let table = object_name(&table_name)?;
            let cols = session.describe_table(&table)?;
            Ok(SqlResult::Schema {
                name: table,
                columns: cols,
            })
        }
        Statement::SetVariable { variables, value, .. } => {
            let key = match variables {
                OneOrManyWithParens::One(v) => object_name(&v)?,
                OneOrManyWithParens::Many(v) => {
                    object_name(v.first().ok_or_else(|| PipelineError::Config("SET missing key".into()))?)?
                }
            };
            let val = value
                .first()
                .map(expr_to_string)
                .transpose()?
                .unwrap_or_default();
            session.set_conf(&key, &val)?;
            Ok(SqlResult::Ok(format!("SET {key} = {val}")))
        }
        Statement::Drop {
            object_type,
            if_exists,
            names,
            ..
        } => {
            match object_type {
                ObjectType::Table | ObjectType::View => {
                    let mut dropped = Vec::new();
                    for name in names {
                        let table = object_name(&name)?;
                        if session.drop_table(&table, if_exists)? {
                            dropped.push(table);
                        }
                    }
                    if dropped.is_empty() {
                        Ok(SqlResult::Ok(String::new()))
                    } else if dropped.len() == 1 {
                        Ok(SqlResult::Ok(format!("Dropped table '{}'", dropped[0])))
                    } else {
                        Ok(SqlResult::Ok(
                            dropped
                                .iter()
                                .map(|t| format!("Dropped table '{t}'"))
                                .collect::<Vec<_>>()
                                .join("\n"),
                        ))
                    }
                }
                other => Err(PipelineError::Config(format!(
                    "unsupported DROP object type: {other}"
                ))),
            }
        }
        other => Err(PipelineError::Config(format!(
            "unsupported SQL statement: {other}"
        ))),
    }
}

fn read_path(
    session: &ElephantSession,
    opts: &CreateTableOptions,
    fmt: ScanFormat,
) -> Result<DataFrame, PipelineError> {
    let csv_options = if fmt == ScanFormat::Csv {
        Some(CsvScanOptions {
            has_header: opts.has_header,
            column_names: opts.column_names.clone(),
            separator: opts.separator.clone(),
        })
    } else {
        None
    };
    let plan = LogicalPlan::Scan {
        paths: vec![opts.path.clone()],
        format: fmt,
        alias: None,
        csv_options,
        glob_columns: opts.glob_columns.clone(),
    };
    Ok(DataFrame::new(plan, session.session_ref()))
}

fn format_from_create(create: &sqlparser::ast::CreateTable) -> ScanFormat {
    let fmt = create
        .file_format
        .as_ref()
        .map(|f| format!("{f}"))
        .or_else(|| {
            create.hive_formats.as_ref().and_then(|h| {
                h.storage.as_ref().map(|s| format!("{s:?}"))
            })
        })
        .unwrap_or_else(|| "csv".into())
        .to_lowercase();
    if fmt.contains("parquet") {
        ScanFormat::Parquet
    } else {
        ScanFormat::Csv
    }
}

fn create_table_options_path(create: &sqlparser::ast::CreateTable) -> Option<String> {
    parse_create_table_options(create)
        .ok()
        .flatten()
        .map(|o| o.path)
}

pub(crate) fn parse_create_table_options(
    create: &sqlparser::ast::CreateTable,
) -> Result<Option<CreateTableOptions>, PipelineError> {
    if let Some(opts) = &create.options {
        if option_path(opts).is_some() {
            return parse_options_list(opts);
        }
    }
    if option_path(&create.with_options).is_some() {
        return parse_options_list(&create.with_options);
    }
    Ok(None)
}

fn parse_options_list(
    opts: &[sqlparser::ast::SqlOption],
) -> Result<Option<CreateTableOptions>, PipelineError> {
    let Some(path) = option_path(opts) else {
        return Ok(None);
    };

    let has_header = option_bool(opts, "has_header").unwrap_or(true);
    let column_names = option_column_names(opts);
    let separator = option_string(opts, "separator").unwrap_or_else(|| ",".into());

    if !has_header && column_names.as_ref().is_none_or(|c| c.is_empty()) {
        return Err(PipelineError::Config(
            "CREATE TABLE OPTIONS: has_header=false requires column_names='col1,col2,...'".into(),
        ));
    }
    if separator.is_empty() {
        return Err(PipelineError::Config(
            "CREATE TABLE OPTIONS: separator must not be empty".into(),
        ));
    }

    let glob_columns = parse_glob_columns_option(opts)?;
    if glob_columns.is_some() && !path_has_glob_wildcards(&path) {
        return Err(PipelineError::Config(
            "CREATE TABLE OPTIONS: glob_columns requires a path with glob wildcards (*, ?, **)".into(),
        ));
    }

    Ok(Some(CreateTableOptions {
        path,
        has_header,
        column_names,
        separator,
        glob_columns,
    }))
}

fn path_has_glob_wildcards(path: &str) -> bool {
    path.contains('*') || path.contains('?')
}

pub(crate) fn parse_glob_columns(raw: &str) -> Result<Option<GlobColumnsSpec>, PipelineError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    let parts: Vec<&str> = trimmed
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .collect();
    if parts.is_empty() {
        return Ok(None);
    }

    let mut indexed = Vec::new();
    let mut sequential = Vec::new();
    let mut has_index = false;
    let mut has_sequential = false;

    for part in parts {
        if let Some((idx_str, name)) = part.split_once(':') {
            if idx_str.chars().all(|c| c.is_ascii_digit()) && !idx_str.is_empty() {
                has_index = true;
                let idx: usize = idx_str.parse().map_err(|_| {
                    PipelineError::Config(format!("glob_columns: invalid index '{idx_str}'"))
                })?;
                let name = name.trim();
                if name.is_empty() {
                    return Err(PipelineError::Config(
                        "glob_columns: index:name requires a non-empty column name".into(),
                    ));
                }
                indexed.push((idx, name.to_string()));
                continue;
            }
        }
        has_sequential = true;
        sequential.push(part.to_string());
    }

    if has_index && has_sequential {
        return Err(PipelineError::Config(
            "glob_columns: cannot mix 'name' and 'index:name' formats".into(),
        ));
    }

    if has_index {
        let mut seen = HashSet::new();
        for (idx, _) in &indexed {
            if !seen.insert(*idx) {
                return Err(PipelineError::Config(format!(
                    "glob_columns: duplicate index {idx}"
                )));
            }
        }
        return Ok(Some(GlobColumnsSpec::Indexed(indexed)));
    }

    Ok(Some(GlobColumnsSpec::Sequential(sequential)))
}

fn parse_glob_columns_option(
    opts: &[sqlparser::ast::SqlOption],
) -> Result<Option<GlobColumnsSpec>, PipelineError> {
    for o in opts {
        if let sqlparser::ast::SqlOption::KeyValue { key, value } = o
            && key.value.eq_ignore_ascii_case("glob_columns")
        {
            if let Some(b) = option_value_to_bool(value) {
                return Ok(if b { Some(GlobColumnsSpec::All) } else { None });
            }
            if let Some(s) = option_value_to_string(value) {
                return parse_glob_columns(&s);
            }
            return Err(PipelineError::Config(
                "CREATE TABLE OPTIONS: glob_columns must be true or a string".into(),
            ));
        }
    }
    Ok(None)
}

fn option_string(opts: &[sqlparser::ast::SqlOption], key: &str) -> Option<String> {
    for o in opts {
        if let sqlparser::ast::SqlOption::KeyValue { key: k, value } = o
            && k.value.eq_ignore_ascii_case(key)
        {
            return option_value_to_string(value);
        }
    }
    None
}

fn option_bool(opts: &[sqlparser::ast::SqlOption], key: &str) -> Option<bool> {
    for o in opts {
        if let sqlparser::ast::SqlOption::KeyValue { key: k, value } = o
            && k.value.eq_ignore_ascii_case(key)
        {
            return option_value_to_bool(value);
        }
    }
    None
}

fn option_column_names(opts: &[sqlparser::ast::SqlOption]) -> Option<Vec<String>> {
    let raw = option_string(opts, "column_names")?;
    let names: Vec<String> = raw
        .split(',')
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
        .map(|s| s.to_string())
        .collect();
    if names.is_empty() {
        None
    } else {
        Some(names)
    }
}

fn option_value_to_bool(value: &SqlExpr) -> Option<bool> {
    match value {
        SqlExpr::Value(Value::Boolean(b)) => Some(*b),
        SqlExpr::Value(Value::SingleQuotedString(s) | Value::DoubleQuotedString(s)) => {
            match s.to_ascii_lowercase().as_str() {
                "true" | "1" | "yes" => Some(true),
                "false" | "0" | "no" => Some(false),
                _ => None,
            }
        }
        _ => None,
    }
}

fn option_path(opts: &[sqlparser::ast::SqlOption]) -> Option<String> {
    for o in opts {
        if let sqlparser::ast::SqlOption::KeyValue { key, value } = o
            && key.value.eq_ignore_ascii_case("path")
        {
            return option_value_to_string(value);
        }
    }
    None
}

fn option_value_to_string(value: &SqlExpr) -> Option<String> {
    match value {
        SqlExpr::Value(Value::SingleQuotedString(s) | Value::DoubleQuotedString(s)) => {
            Some(s.clone())
        }
        _ => None,
    }
}

pub fn plan_query(
    session: &ElephantSession,
    query: &Query,
    table_sample: Option<TableSampleSpec>,
) -> Result<DataFrame, PipelineError> {
    let mut plan = plan_set_expr(session, query.body.as_ref(), table_sample)?;
    if let Some(order_by) = &query.order_by
        && !order_by.exprs.is_empty() {
            let by: Vec<String> = order_by
                .exprs
                .iter()
                .map(|o| expr_to_column_name(&o.expr))
                .collect::<Result<_, _>>()?;
            plan = LogicalPlan::Sort {
                input: Arc::new(plan),
                by,
                limit: None,
            };
        }
    if let Some(limit) = &query.limit
        && let SqlExpr::Value(Value::Number(n, _)) = limit
            && let Ok(n) = n.parse::<usize>() {
                plan = LogicalPlan::Limit {
                    input: Arc::new(plan),
                    n,
                };
            }
    Ok(DataFrame::new(plan, session.session_ref()))
}

fn plan_set_expr(
    session: &ElephantSession,
    body: &SetExpr,
    table_sample: Option<TableSampleSpec>,
) -> Result<LogicalPlan, PipelineError> {
    match body {
        SetExpr::Select(select) => plan_select(session, select, table_sample),
        SetExpr::Query(q) => Ok(plan_query(session, q, table_sample)?.plan().clone()),
        SetExpr::SetOperation { left, right, .. } => {
            let l = plan_set_expr(session, left, None)?;
            let r = plan_set_expr(session, right, None)?;
            Ok(LogicalPlan::Union {
                inputs: vec![Arc::new(l), Arc::new(r)],
            })
        }
        other => Err(PipelineError::Config(format!("unsupported query body: {other}"))),
    }
}

fn plan_select(
    session: &ElephantSession,
    select: &Select,
    table_sample: Option<TableSampleSpec>,
) -> Result<LogicalPlan, PipelineError> {
    if select.from.is_empty() {
        return Err(PipelineError::Config("SELECT requires FROM clause".into()));
    }
    let mut plan = plan_from(session, &select.from[0])?;
    if let Some(spec) = table_sample {
        plan = wrap_table_sample(plan, &spec);
    }
    for j in &select.from[0].joins {
        plan = plan_join(session, plan, j)?;
    }
    if let Some(selection) = &select.selection {
        plan = apply_where_expr(session, plan, selection)?;
    }

    let items = plan_select_items(&select.projection)?;
    let group_exprs = match &select.group_by {
        GroupByExpr::Expressions(exprs, _) if !exprs.is_empty() => exprs
            .iter()
            .map(expr_to_column_name)
            .collect::<Result<Vec<_>, _>>()?,
        _ => Vec::new(),
    };

    if let Some(items) = &items {
        let has_agg = items
            .iter()
            .any(|i| matches!(i.expr, SelectExpr::Agg(_)));
        let has_scalar = items.iter().any(|i| {
            matches!(
                i.expr,
                SelectExpr::Transform(_) | SelectExpr::Arithmetic(_) | SelectExpr::Literal(_)
            )
        });
        if has_agg && has_scalar {
            return Err(PipelineError::Config(
                "SELECT 不支持在同一查询中混用聚合函数与标量函数/表达式/常量".into(),
            ));
        }

        if has_agg {
            let aggs: Vec<AggregationDef> = items
                .iter()
                .filter_map(|i| {
                    if let SelectExpr::Agg(agg) = &i.expr {
                        Some(agg.clone())
                    } else {
                        None
                    }
                })
                .collect();
            let keys = if group_exprs.is_empty() {
                vec![]
            } else {
                group_exprs.clone()
            };
            validate_group_by_columns(items, &keys)?;
            plan = LogicalPlan::GroupBy {
                input: Arc::new(plan),
                keys,
                aggregations: aggs.clone(),
            };
            if let Some(having) = &select.having {
                plan = apply_having_expr(session, plan, having, &aggs)?;
            }
        } else if !group_exprs.is_empty() {
            plan = LogicalPlan::GroupBy {
                input: Arc::new(plan),
                keys: group_exprs,
                aggregations: vec![],
            };
        } else {
            let transforms: Vec<TransformDef> = items
                .iter()
                .filter_map(|i| {
                    if let SelectExpr::Transform(t) = &i.expr {
                        Some(t.as_ref().clone())
                    } else {
                        None
                    }
                })
                .collect();
            let expanding = transforms
                .iter()
                .filter(|t| transform_def_expands_rows(t))
                .count();
            if expanding > 1 {
                return Err(PipelineError::Config(
                    "SELECT 不支持在同一查询中使用多个行展开函数（explode/json_explode/xml_explode 等）".into(),
                ));
            }
            if !transforms.is_empty() {
                let input_columns = transform_required_columns(&transforms);
                plan = LogicalPlan::Transform {
                    input: Arc::new(plan),
                    transforms,
                    input_columns: Some(input_columns),
                };
            }
            let expressions: Vec<ExpressionDef> = items
                .iter()
                .filter_map(|i| {
                    if let SelectExpr::Arithmetic(e) = &i.expr {
                        Some(e.clone())
                    } else {
                        None
                    }
                })
                .collect();
            if !expressions.is_empty() {
                plan = LogicalPlan::WithColumns {
                    input: Arc::new(plan),
                    expressions,
                };
            }
            let literals: Vec<ExpressionDef> = items
                .iter()
                .filter_map(|i| {
                    if let SelectExpr::Literal(e) = &i.expr {
                        Some(e.clone())
                    } else {
                        None
                    }
                })
                .collect();
            if !literals.is_empty() {
                plan = LogicalPlan::WithColumns {
                    input: Arc::new(plan),
                    expressions: literals,
                };
            }
        }
    } else if !group_exprs.is_empty() {
        plan = LogicalPlan::GroupBy {
            input: Arc::new(plan),
            keys: group_exprs,
            aggregations: vec![],
        };
    }

    if select.distinct.is_some() {
        plan = LogicalPlan::Distinct {
            input: Arc::new(plan),
        };
    }

    let columns = items.map(|items| items.iter().map(|i| i.output_name.clone()).collect());
    if columns.is_some() {
        plan = LogicalPlan::Project {
            input: Arc::new(plan),
            columns,
        };
    }
    Ok(plan)
}

fn plan_from(session: &ElephantSession, from: &TableWithJoins) -> Result<LogicalPlan, PipelineError> {
    plan_table_factor(session, &from.relation)
}

fn plan_table_factor(session: &ElephantSession, factor: &TableFactor) -> Result<LogicalPlan, PipelineError> {
    match factor {
        TableFactor::Table { name, .. } => {
            let ident = object_name(name)?;
            if looks_like_path(&ident) {
                return Err(PipelineError::Config(
                    "不支持在 FROM 中直接读取文件路径；请先用 CREATE TABLE OPTIONS(path=...) 注册表，再 SELECT FROM 表名".into(),
                ));
            }
            Ok(LogicalPlan::table(ident))
        }
        TableFactor::Derived { subquery, .. } => {
            Ok(plan_query(session, subquery, None)?.plan().clone())
        }
        other => Err(PipelineError::Config(format!("unsupported FROM: {other}"))),
    }
}

fn plan_join(session: &ElephantSession, left: LogicalPlan, join: &Join) -> Result<LogicalPlan, PipelineError> {
    let right = plan_table_factor(session, &join.relation)?;
    let (how, on) = match &join.join_operator {
        JoinOperator::Inner(c) => (JoinType::Inner, join_columns(c)?),
        JoinOperator::LeftOuter(c) => (JoinType::Left, join_columns(c)?),
        JoinOperator::RightOuter(c) => (JoinType::Right, join_columns(c)?),
        other => return Err(PipelineError::Config(format!("unsupported JOIN: {other:?}"))),
    };
    Ok(LogicalPlan::Join {
        left: Arc::new(left),
        right: Arc::new(right),
        on,
        how,
    })
}

fn join_columns(c: &JoinConstraint) -> Result<Vec<String>, PipelineError> {
    match c {
        JoinConstraint::On(expr) => {
            if let SqlExpr::BinaryOp { left, op, right } = expr
                && op.to_string() == "=" {
                    return Ok(vec![expr_to_column_name(left)?, expr_to_column_name(right)?]);
                }
            Err(PipelineError::Config("JOIN ON must be equality".into()))
        }
        JoinConstraint::Using(cols) => Ok(cols.iter().map(|c| c.value.clone()).collect()),
        other => Err(PipelineError::Config(format!("unsupported JOIN constraint: {other:?}"))),
    }
}

#[derive(Debug, Clone)]
enum SelectExpr {
    Column(String),
    Agg(AggregationDef),
    Transform(Box<TransformDef>),
    Arithmetic(ExpressionDef),
    Literal(ExpressionDef),
}

#[derive(Debug, Clone)]
struct PlannedSelectItem {
    output_name: String,
    expr: SelectExpr,
}

fn plan_select_items(items: &[SelectItem]) -> Result<Option<Vec<PlannedSelectItem>>, PipelineError> {
    if items.len() == 1 && matches!(items[0], SelectItem::Wildcard(_)) {
        return Ok(None);
    }
    if items.iter().any(|item| {
        matches!(
            item,
            SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(_, _)
        )
    }) {
        return Ok(None);
    }

    items
        .iter()
        .map(parse_select_item)
        .collect::<Result<Vec<_>, _>>()
        .map(Some)
}

fn parse_select_item(item: &SelectItem) -> Result<PlannedSelectItem, PipelineError> {
    match item {
        SelectItem::UnnamedExpr(expr) => {
            let expr = parse_select_expr(expr, None)?;
            let output_name = default_output_name(&expr)?;
            Ok(PlannedSelectItem {
                output_name,
                expr,
            })
        }
        SelectItem::ExprWithAlias { expr, alias } => {
            let output_name = alias.value.clone();
            let expr = parse_select_expr(expr, Some(&output_name))?;
            Ok(PlannedSelectItem {
                output_name,
                expr,
            })
        }
        SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(_, _) => Err(
            PipelineError::Config("unexpected wildcard in SELECT item".into()),
        ),
    }
}

fn default_output_name(expr: &SelectExpr) -> Result<String, PipelineError> {
    match expr {
        SelectExpr::Column(name) => Ok(name.clone()),
        SelectExpr::Agg(agg) => Ok(agg.alias.clone()),
        SelectExpr::Transform(t) => Ok(t
            .alias
            .clone()
            .unwrap_or_else(|| t.column.clone())),
        SelectExpr::Arithmetic(e) => Ok(e.alias.clone()),
        SelectExpr::Literal(e) => Ok(e.alias.clone()),
    }
}

fn parse_select_expr(
    expr: &SqlExpr,
    alias: Option<&str>,
) -> Result<SelectExpr, PipelineError> {
    match expr {
        SqlExpr::Identifier(_) | SqlExpr::CompoundIdentifier(_) => {
            Ok(SelectExpr::Column(expr_to_column_name(expr)?))
        }
        SqlExpr::Function(f) => {
            if is_aggregate_function(f) {
                Ok(SelectExpr::Agg(parse_aggregate_function(f, alias)?))
            } else {
                Ok(SelectExpr::Transform(Box::new(parse_scalar_function(f, alias)?)))
            }
        }
        SqlExpr::BinaryOp { left, op, right } if is_arithmetic_op(op) => {
            let expr_str = binary_op_to_expr(left, op, right)?;
            Ok(SelectExpr::Arithmetic(ExpressionDef {
                alias: alias
                    .map(str::to_string)
                    .ok_or_else(|| PipelineError::Config(
                        "算术表达式需要 AS 别名，例如 SELECT price * qty AS amount".into(),
                    ))?,
                expr: expr_str,
                value: None,
            }))
        }
        SqlExpr::Value(v) => Ok(SelectExpr::Literal(ExpressionDef {
            alias: alias.map(str::to_string).ok_or_else(|| {
                PipelineError::Config(
                    "常量列需要 AS 别名或隐式别名，例如 SELECT 'aa' AS bb 或 SELECT 'aa' bb".into(),
                )
            })?,
            value: Some(expr_to_yaml_value(&SqlExpr::Value(v.clone()))?),
            expr: String::new(),
        })),
        other => Err(PipelineError::Config(format!(
            "unsupported SELECT expression: {other}"
        ))),
    }
}

fn is_aggregate_function(f: &Function) -> bool {
    matches!(
        f.name.to_string().to_ascii_lowercase().as_str(),
        "count" | "sum" | "avg" | "min" | "max"
    )
}

fn is_arithmetic_op(op: &sqlparser::ast::BinaryOperator) -> bool {
    matches!(
        op,
        sqlparser::ast::BinaryOperator::Plus
            | sqlparser::ast::BinaryOperator::Minus
            | sqlparser::ast::BinaryOperator::Multiply
            | sqlparser::ast::BinaryOperator::Divide
    )
}

fn parse_aggregate_function(
    f: &Function,
    alias: Option<&str>,
) -> Result<AggregationDef, PipelineError> {
    let func_name = f.name.to_string().to_ascii_lowercase();
    let (column, function) = match func_name.as_str() {
        "count" => {
            let column = parse_count_column(f)?;
            (column, "count".to_string())
        }
        "sum" | "min" | "max" => {
            let column = function_first_column_arg(f)?;
            (column, func_name.clone())
        }
        "avg" => {
            let column = function_first_column_arg(f)?;
            (column, "mean".to_string())
        }
        other => {
            return Err(PipelineError::Config(format!(
                "unsupported aggregate function: {other}"
            )))
        }
    };

    let default_alias = if function == "count" && column == "*" {
        "count".to_string()
    } else {
        format!("{function}_{column}")
    };

    Ok(AggregationDef {
        column,
        function,
        alias: alias.map(str::to_string).unwrap_or(default_alias),
        quantile: None,
    })
}

fn function_arg_slice(f: &Function) -> Result<&[FunctionArg], PipelineError> {
    match &f.args {
        FunctionArguments::None => Ok(&[]),
        FunctionArguments::List(list) => Ok(&list.args),
        FunctionArguments::Subquery(_) => Err(PipelineError::Config(
            "不支持子查询作为函数参数".into(),
        )),
    }
}

fn parse_count_column(f: &Function) -> Result<String, PipelineError> {
    let args = function_arg_slice(f)?;
    if args.is_empty() {
        return Ok("*".into());
    }
    match &args[0] {
        FunctionArg::Unnamed(FunctionArgExpr::Wildcard) => Ok("*".into()),
        FunctionArg::Unnamed(FunctionArgExpr::QualifiedWildcard(_)) => Ok("*".into()),
        FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) => match expr {
            SqlExpr::Value(Value::Number(n, _)) if n.parse::<i64>().is_ok() => Ok("*".into()),
            _ => Ok(expr_to_column_name(expr)?),
        },
        other => Err(PipelineError::Config(format!(
            "unsupported count() argument: {other:?}"
        ))),
    }
}

fn normalize_scalar_function_name(name: &str) -> &str {
    match name {
        "explod" => "explode",
        other => other,
    }
}

fn parse_scalar_function(
    f: &Function,
    alias: Option<&str>,
) -> Result<TransformDef, PipelineError> {
    let name = normalize_scalar_function_name(&f.name.to_string().to_ascii_lowercase()).to_string();
    if name == "explode" {
        return parse_explode_function(f, alias);
    }
    let column = function_first_column_arg(f)?;
    match name.as_str() {
        "upper" => Ok(simple_transform("uppercase", column, alias)),
        "lower" => Ok(simple_transform("lowercase", column, alias)),
        "trim" => Ok(simple_transform("trim", column, alias)),
        "substring" | "substr" => parse_substring_function(f, &column, alias),
        "regexp_extract" | "regex_extract" => parse_regexp_extract_function(f, &column, alias),
        "regexp_replace" | "regex_replace" => parse_regexp_replace_function(f, &column, alias),
        "json_extract" => parse_json_extract_function(f, &column, alias),
        "json_explode" => parse_json_explode_function(f, &column, alias),
        "xml_extract" => parse_xml_extract_function(f, &column, alias),
        "xml_explode" => parse_xml_explode_function(f, &column, alias),
        other => Err(PipelineError::Config(format!(
            "unsupported scalar function: {other}"
        ))),
    }
}

fn simple_transform(action: &str, column: String, alias: Option<&str>) -> TransformDef {
    TransformDef {
        column,
        action: action.into(),
        alias: alias.map(str::to_string),
        actions: None,
        args: None,
        condition: None,
        then_value: None,
        else_value: None,
        cases: None,
        default: None,
    }
}

fn transform_def_expands_rows(def: &TransformDef) -> bool {
    matches!(
        def.action.as_str(),
        "explode" | "json_explode" | "xml_explode" | "regex_explode"
    ) || def.actions.as_ref().is_some_and(|acts| {
        acts.iter().any(|a| {
            matches!(
                a.action.as_str(),
                "explode" | "json_explode" | "xml_explode" | "regex_explode"
            )
        })
    })
}

fn transform_with_args(
    action: &str,
    column: String,
    alias: Option<&str>,
    args: HashMap<String, serde_yaml::Value>,
) -> TransformDef {
    TransformDef {
        column,
        action: action.into(),
        alias: alias.map(str::to_string),
        actions: None,
        args: Some(args),
        condition: None,
        then_value: None,
        else_value: None,
        cases: None,
        default: None,
    }
}

fn function_string_literal(expr: &SqlExpr, label: &str) -> Result<String, PipelineError> {
    match expr {
        SqlExpr::Value(Value::SingleQuotedString(s) | Value::DoubleQuotedString(s)) => {
            Ok(s.clone())
        }
        other => Err(PipelineError::Config(format!(
            "{label} 需要字符串字面量，got {other}"
        ))),
    }
}

fn parse_regexp_extract_function(
    f: &Function,
    column: &str,
    alias: Option<&str>,
) -> Result<TransformDef, PipelineError> {
    let args = function_expr_args(f)?;
    if args.len() < 2 {
        return Err(PipelineError::Config(
            "regexp_extract() 需要 pattern 参数".into(),
        ));
    }
    let pattern = function_string_literal(args[1], "regexp_extract pattern")?;
    let group_index = if args.len() >= 3 {
        expr_to_usize(args[2])?
    } else {
        1
    };
    let mut arg_map = HashMap::new();
    arg_map.insert("pattern".into(), serde_yaml::Value::String(pattern));
    arg_map.insert(
        "groups".into(),
        serde_yaml::Value::Sequence(vec![serde_yaml::Value::Mapping({
            let mut m = serde_yaml::Mapping::new();
            m.insert(
                serde_yaml::Value::String("name".into()),
                serde_yaml::Value::String(format!("g{group_index}")),
            );
            m.insert(
                serde_yaml::Value::String("index".into()),
                serde_yaml::Value::Number(group_index.into()),
            );
            m
        })]),
    );
    Ok(transform_with_args(
        "regex_extract",
        column.to_string(),
        alias,
        arg_map,
    ))
}

fn parse_regexp_replace_function(
    f: &Function,
    column: &str,
    alias: Option<&str>,
) -> Result<TransformDef, PipelineError> {
    let args = function_expr_args(f)?;
    if args.len() < 3 {
        return Err(PipelineError::Config(
            "regexp_replace() 需要 pattern 与 replacement 参数".into(),
        ));
    }
    let pattern = function_string_literal(args[1], "regexp_replace pattern")?;
    let replacement = function_string_literal(args[2], "regexp_replace replacement")?;
    let mut arg_map = HashMap::new();
    arg_map.insert("pattern".into(), serde_yaml::Value::String(pattern));
    arg_map.insert(
        "replacement".into(),
        serde_yaml::Value::String(replacement),
    );
    Ok(transform_with_args(
        "regex_replace",
        column.to_string(),
        alias,
        arg_map,
    ))
}

fn parse_json_extract_function(
    f: &Function,
    column: &str,
    alias: Option<&str>,
) -> Result<TransformDef, PipelineError> {
    let args = function_expr_args(f)?;
    if args.len() < 2 {
        return Err(PipelineError::Config(
            "json_extract() 需要 JSONPath 参数".into(),
        ));
    }
    let path = function_string_literal(args[1], "json_extract path")?;
    let mut arg_map = HashMap::new();
    arg_map.insert("path".into(), serde_yaml::Value::String(path));
    Ok(transform_with_args(
        "json_extract",
        column.to_string(),
        alias,
        arg_map,
    ))
}

fn parse_json_explode_function(
    f: &Function,
    column: &str,
    alias: Option<&str>,
) -> Result<TransformDef, PipelineError> {
    let args = function_expr_args(f)?;
    if args.len() < 2 {
        return Err(PipelineError::Config(
            "json_explode() 需要 JSONPath 参数".into(),
        ));
    }
    let path = function_string_literal(args[1], "json_explode path")?;
    let mut arg_map = HashMap::new();
    arg_map.insert("path".into(), serde_yaml::Value::String(path));
    Ok(transform_with_args(
        "json_explode",
        column.to_string(),
        alias,
        arg_map,
    ))
}

fn parse_xml_extract_function(
    f: &Function,
    column: &str,
    alias: Option<&str>,
) -> Result<TransformDef, PipelineError> {
    let args = function_expr_args(f)?;
    if args.len() < 2 {
        return Err(PipelineError::Config(
            "xml_extract() 需要 XPath 参数".into(),
        ));
    }
    let path = function_string_literal(args[1], "xml_extract path")?;
    let mut arg_map = HashMap::new();
    arg_map.insert("path".into(), serde_yaml::Value::String(path));
    Ok(transform_with_args(
        "xml_extract",
        column.to_string(),
        alias,
        arg_map,
    ))
}

fn parse_xml_explode_function(
    f: &Function,
    column: &str,
    alias: Option<&str>,
) -> Result<TransformDef, PipelineError> {
    let args = function_expr_args(f)?;
    if args.len() < 2 {
        return Err(PipelineError::Config(
            "xml_explode() 需要 XPath 参数".into(),
        ));
    }
    let path = function_string_literal(args[1], "xml_explode path")?;
    let mut arg_map = HashMap::new();
    arg_map.insert("path".into(), serde_yaml::Value::String(path));
    Ok(transform_with_args(
        "xml_explode",
        column.to_string(),
        alias,
        arg_map,
    ))
}

fn parse_explode_function(
    f: &Function,
    alias: Option<&str>,
) -> Result<TransformDef, PipelineError> {
    let args = function_expr_args(f)?;
    if args.len() < 2 {
        return Err(PipelineError::Config(
            "explode() 需要 delimiter 参数".into(),
        ));
    }
    let (column, mut pre) = parse_function_input(args[0], 0)?;
    let delimiter = function_string_literal(args[1], "explode delimiter")?;
    let mut arg_map = HashMap::new();
    arg_map.insert(
        "delimiter".into(),
        serde_yaml::Value::String(delimiter),
    );
    pre.push(TransformAction {
        action: "explode".into(),
        args: Some(arg_map),
        condition: None,
        then_value: None,
        else_value: None,
        cases: None,
        default: None,
    });
    Ok(TransformDef {
        column,
        action: String::new(),
        alias: alias.map(str::to_string),
        actions: Some(pre),
        args: None,
        condition: None,
        then_value: None,
        else_value: None,
        cases: None,
        default: None,
    })
}

const MAX_FUNCTION_NESTING: usize = 8;

fn parse_function_input(
    expr: &SqlExpr,
    depth: usize,
) -> Result<(String, Vec<TransformAction>), PipelineError> {
    if depth > MAX_FUNCTION_NESTING {
        return Err(PipelineError::Config(format!(
            "函数嵌套深度超过 {MAX_FUNCTION_NESTING} 层"
        )));
    }
    match expr {
        SqlExpr::Identifier(_) | SqlExpr::CompoundIdentifier(_) => {
            Ok((expr_to_column_name(expr)?, Vec::new()))
        }
        SqlExpr::Function(f) => {
            if is_aggregate_function(f) {
                return Err(PipelineError::Config(
                    "嵌套函数参数不支持聚合函数".into(),
                ));
            }
            let inner = parse_scalar_function(f, None)?;
            let action = transform_def_to_action(&inner)?;
            Ok((inner.column, vec![action]))
        }
        other => Err(PipelineError::Config(format!(
            "expected column name or scalar function, got {other}"
        ))),
    }
}

fn transform_def_to_action(def: &TransformDef) -> Result<TransformAction, PipelineError> {
    if def.actions.is_some() {
        return Err(PipelineError::Config(
            "嵌套函数暂不支持多动作 transform 作为参数".into(),
        ));
    }
    if def.action.is_empty() {
        return Err(PipelineError::Config(
            "嵌套函数缺少 transform action".into(),
        ));
    }
    Ok(TransformAction {
        action: def.action.clone(),
        args: def.args.clone(),
        condition: def.condition.clone(),
        then_value: def.then_value.clone(),
        else_value: def.else_value.clone(),
        cases: def.cases.clone(),
        default: def.default.clone(),
    })
}

fn parse_substring_function(
    f: &Function,
    column: &str,
    alias: Option<&str>,
) -> Result<TransformDef, PipelineError> {
    let args = function_expr_args(f)?;
    if args.len() < 2 {
        return Err(PipelineError::Config(
            "substring() 需要至少 start 参数".into(),
        ));
    }
    let start = expr_to_usize(args[1])?;
    let length = if args.len() >= 3 {
        Some(expr_to_usize(args[2])?)
    } else {
        None
    };

    let mut arg_map = HashMap::new();
    arg_map.insert(
        "start".into(),
        serde_yaml::Value::Number(start.into()),
    );
    if let Some(len) = length {
        arg_map.insert("length".into(), serde_yaml::Value::Number(len.into()));
    }

    Ok(TransformDef {
        column: column.to_string(),
        action: "substring".into(),
        alias: alias.map(str::to_string),
        actions: None,
        args: Some(arg_map),
        condition: None,
        then_value: None,
        else_value: None,
        cases: None,
        default: None,
    })
}

fn function_first_column_arg(f: &Function) -> Result<String, PipelineError> {
    let args = function_expr_args(f)?;
    if args.is_empty() {
        return Err(PipelineError::Config(format!(
            "函数 {}() 缺少列参数",
            f.name
        )));
    }
    expr_to_column_name(args[0])
}

fn function_expr_args(f: &Function) -> Result<Vec<&SqlExpr>, PipelineError> {
    function_arg_slice(f)?
        .iter()
        .map(|arg| match arg {
            FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) => Ok(expr),
            FunctionArg::Unnamed(FunctionArgExpr::Wildcard) => {
                Err(PipelineError::Config("unexpected '*' argument".into()))
            }
            other => Err(PipelineError::Config(format!(
                "unsupported function argument: {other:?}"
            ))),
        })
        .collect()
}

fn binary_op_to_expr(
    left: &SqlExpr,
    op: &sqlparser::ast::BinaryOperator,
    right: &SqlExpr,
) -> Result<String, PipelineError> {
    let l = expr_to_arith_token(left)?;
    let r = expr_to_arith_token(right)?;
    let op_s = match op {
        sqlparser::ast::BinaryOperator::Plus => "+",
        sqlparser::ast::BinaryOperator::Minus => "-",
        sqlparser::ast::BinaryOperator::Multiply => "*",
        sqlparser::ast::BinaryOperator::Divide => "/",
        other => {
            return Err(PipelineError::Config(format!(
                "unsupported arithmetic operator: {other}"
            )))
        }
    };
    Ok(format!("{l} {op_s} {r}"))
}

fn expr_to_arith_token(expr: &SqlExpr) -> Result<String, PipelineError> {
    match expr {
        SqlExpr::Identifier(i) => Ok(i.value.clone()),
        SqlExpr::CompoundIdentifier(parts) => Ok(parts
            .iter()
            .map(|p| p.value.as_str())
            .collect::<Vec<_>>()
            .join(".")),
        SqlExpr::Value(Value::Number(n, _)) => Ok(n.clone()),
        other => Err(PipelineError::Config(format!(
            "算术表达式仅支持列名或数字字面量，got {other}"
        ))),
    }
}

fn expr_to_usize(expr: &SqlExpr) -> Result<usize, PipelineError> {
    match expr {
        SqlExpr::Value(Value::Number(n, _)) => n
            .parse::<usize>()
            .map_err(|_| PipelineError::Config(format!("invalid number: {n}"))),
        other => Err(PipelineError::Config(format!(
            "expected numeric literal, got {other}"
        ))),
    }
}

fn apply_where_expr(
    session: &ElephantSession,
    plan: LogicalPlan,
    expr: &SqlExpr,
) -> Result<LogicalPlan, PipelineError> {
    match expr {
        SqlExpr::BinaryOp { left, op, right } if op.to_string() == "AND" => {
            let plan = apply_where_expr(session, plan, left)?;
            apply_where_expr(session, plan, right)
        }
        SqlExpr::BinaryOp { left, op, right } => Ok(wrap_filter(
            plan,
            vec![ConditionRule {
                column: expr_to_column_name(left)?,
                op: sql_op(op)?,
                value: expr_to_yaml_value(right)?,
            }],
        )),
        SqlExpr::InList {
            expr,
            list,
            negated,
        } => Ok(wrap_filter(
            plan,
            vec![in_list_condition(
                expr_to_column_name(expr)?,
                list,
                *negated,
            )?],
        )),
        SqlExpr::InSubquery {
            expr,
            subquery,
            negated,
        } => plan_in_subquery_filter(
            session,
            plan,
            expr_to_column_name(expr)?,
            subquery,
            *negated,
        ),
        other => Err(PipelineError::Config(format!("unsupported WHERE: {other}"))),
    }
}

fn apply_having_expr(
    session: &ElephantSession,
    plan: LogicalPlan,
    expr: &SqlExpr,
    aggs: &[AggregationDef],
) -> Result<LogicalPlan, PipelineError> {
    match expr {
        SqlExpr::BinaryOp { left, op, right } if op.to_string() == "AND" => {
            let plan = apply_having_expr(session, plan, left, aggs)?;
            apply_having_expr(session, plan, right, aggs)
        }
        SqlExpr::BinaryOp { left, op, right } => Ok(wrap_filter(
            plan,
            vec![ConditionRule {
                column: having_expr_to_column(left, aggs)?,
                op: sql_op(op)?,
                value: expr_to_yaml_value(right)?,
            }],
        )),
        SqlExpr::InList {
            expr,
            list,
            negated,
        } => Ok(wrap_filter(
            plan,
            vec![in_list_condition(
                having_expr_to_column(expr, aggs)?,
                list,
                *negated,
            )?],
        )),
        SqlExpr::InSubquery {
            expr,
            subquery,
            negated,
        } => plan_in_subquery_filter(
            session,
            plan,
            having_expr_to_column(expr, aggs)?,
            subquery,
            *negated,
        ),
        other => Err(PipelineError::Config(format!("unsupported HAVING: {other}"))),
    }
}

fn wrap_filter(plan: LogicalPlan, conditions: Vec<ConditionRule>) -> LogicalPlan {
    LogicalPlan::Filter {
        input: Arc::new(plan),
        conditions,
    }
}

fn in_list_condition(
    column: String,
    list: &[SqlExpr],
    negated: bool,
) -> Result<ConditionRule, PipelineError> {
    let values: Vec<serde_yaml::Value> = list
        .iter()
        .map(expr_to_yaml_value)
        .collect::<Result<_, _>>()?;
    Ok(ConditionRule {
        column,
        op: if negated { "notin".into() } else { "isin".into() },
        value: serde_yaml::Value::Sequence(values),
    })
}

fn plan_in_subquery_filter(
    session: &ElephantSession,
    plan: LogicalPlan,
    column: String,
    subquery: &Query,
    negated: bool,
) -> Result<LogicalPlan, PipelineError> {
    ensure_non_correlated_subquery(subquery)?;
    let subquery_column = subquery_single_output_column(subquery)?;
    let sub_plan = plan_query(session, subquery, None)?.plan().clone();
    Ok(LogicalPlan::InSubqueryFilter {
        input: Arc::new(plan),
        column,
        subquery: Arc::new(sub_plan),
        subquery_column,
        negated,
    })
}

fn subquery_single_output_column(query: &Query) -> Result<String, PipelineError> {
    let select = match query.body.as_ref() {
        SetExpr::Select(s) => s,
        SetExpr::Query(q) => return subquery_single_output_column(q),
        other => {
            return Err(PipelineError::Config(format!(
                "IN subquery unsupported body: {other}"
            )));
        }
    };
    let items = plan_select_items(&select.projection)?.ok_or_else(|| {
        PipelineError::Config("IN subquery requires single explicit column, not *".into())
    })?;
    if items.len() != 1 {
        return Err(PipelineError::Config(format!(
            "IN subquery must return exactly one column, got {}",
            items.len()
        )));
    }
    Ok(items[0].output_name.clone())
}

fn ensure_non_correlated_subquery(query: &Query) -> Result<(), PipelineError> {
    let select = match query.body.as_ref() {
        SetExpr::Select(s) => s,
        SetExpr::Query(q) => return ensure_non_correlated_subquery(q),
        _ => return Ok(()),
    };
    if select.from.is_empty() {
        return Ok(());
    }
    let inner = collect_subquery_table_names(select);
    if select
        .selection
        .as_ref()
        .is_some_and(|e| expr_references_outer_table(e, &inner))
    {
        return Err(PipelineError::Config(
            "correlated IN subquery not supported".into(),
        ));
    }
    if select.having.as_ref().is_some_and(|e| expr_references_outer_table(e, &inner)) {
        return Err(PipelineError::Config(
            "correlated IN subquery not supported".into(),
        ));
    }
    Ok(())
}

fn collect_subquery_table_names(select: &Select) -> HashSet<String> {
    let mut names = HashSet::new();
    if let Some(from) = select.from.first() {
        collect_table_with_joins_names(from, &mut names);
    }
    names
}

fn collect_table_with_joins_names(from: &TableWithJoins, names: &mut HashSet<String>) {
    collect_table_factor_names(&from.relation, names);
    for j in &from.joins {
        collect_table_factor_names(&j.relation, names);
    }
}

fn collect_table_factor_names(factor: &TableFactor, names: &mut HashSet<String>) {
    match factor {
        TableFactor::Table { name, alias, .. } => {
            if let Ok(n) = object_name(name) {
                names.insert(n);
            }
            if let Some(a) = alias {
                names.insert(a.name.value.clone());
            }
        }
        TableFactor::Derived { alias, .. } => {
            if let Some(a) = alias {
                names.insert(a.name.value.clone());
            }
        }
        _ => {}
    }
}

fn expr_references_outer_table(expr: &SqlExpr, inner: &HashSet<String>) -> bool {
    match expr {
        SqlExpr::CompoundIdentifier(parts) if !parts.is_empty() => {
            !inner.contains(&parts[0].value)
        }
        SqlExpr::BinaryOp { left, op: _, right } => {
            expr_references_outer_table(left, inner)
                || expr_references_outer_table(right, inner)
        }
        SqlExpr::InList { expr, list, .. } => {
            expr_references_outer_table(expr, inner)
                || list.iter().any(|e| expr_references_outer_table(e, inner))
        }
        SqlExpr::InSubquery { expr, .. } => expr_references_outer_table(expr, inner),
        SqlExpr::Nested(inner_expr) => expr_references_outer_table(inner_expr, inner),
        SqlExpr::UnaryOp { expr, .. } => expr_references_outer_table(expr, inner),
        SqlExpr::IsNull(expr) | SqlExpr::IsNotNull(expr) => {
            expr_references_outer_table(expr, inner)
        }
        SqlExpr::Between {
            expr,
            low,
            high,
            ..
        } => {
            expr_references_outer_table(expr, inner)
                || expr_references_outer_table(low, inner)
                || expr_references_outer_table(high, inner)
        }
        SqlExpr::Function(f) => function_args_reference_outer(f, inner),
        _ => false,
    }
}

fn function_args_reference_outer(f: &Function, inner: &HashSet<String>) -> bool {
    function_arg_slice(f)
        .ok()
        .into_iter()
        .flatten()
        .any(|arg| match arg {
            FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) => expr_references_outer_table(e, inner),
            _ => false,
        })
}

#[allow(dead_code)]
fn expr_to_conditions(expr: &SqlExpr) -> Result<Vec<ConditionRule>, PipelineError> {
    match expr {
        SqlExpr::BinaryOp { left, op, right } if op.to_string() == "AND" => {
            let mut v = expr_to_conditions(left)?;
            v.extend(expr_to_conditions(right)?);
            Ok(v)
        }
        SqlExpr::BinaryOp { left, op, right } => Ok(vec![ConditionRule {
            column: expr_to_column_name(left)?,
            op: sql_op(op)?,
            value: expr_to_yaml_value(right)?,
        }]),
        SqlExpr::InList {
            expr,
            list,
            negated,
        } => Ok(vec![in_list_condition(
            expr_to_column_name(expr)?,
            list,
            *negated,
        )?]),
        other => Err(PipelineError::Config(format!("unsupported WHERE: {other}"))),
    }
}

#[allow(dead_code)]
fn apply_having(
    plan: LogicalPlan,
    having: &SqlExpr,
    aggs: &[AggregationDef],
) -> Result<LogicalPlan, PipelineError> {
    Ok(wrap_filter(
        plan,
        having_to_conditions(having, aggs)?,
    ))
}

fn having_to_conditions(
    having: &SqlExpr,
    aggs: &[AggregationDef],
) -> Result<Vec<ConditionRule>, PipelineError> {
    match having {
        SqlExpr::BinaryOp { left, op, right } if op.to_string() == "AND" => {
            let mut v = having_to_conditions(left, aggs)?;
            v.extend(having_to_conditions(right, aggs)?);
            Ok(v)
        }
        SqlExpr::BinaryOp { left, op, right } => Ok(vec![ConditionRule {
            column: having_expr_to_column(left, aggs)?,
            op: sql_op(op)?,
            value: expr_to_yaml_value(right)?,
        }]),
        other => Err(PipelineError::Config(format!("unsupported HAVING: {other}"))),
    }
}

fn having_expr_to_column(
    expr: &SqlExpr,
    aggs: &[AggregationDef],
) -> Result<String, PipelineError> {
    match expr {
        SqlExpr::Identifier(i) => Ok(i.value.clone()),
        SqlExpr::Function(f) => {
            let parsed = parse_aggregate_function(f, None)?;
            aggs.iter()
                .find(|a| a.function == parsed.function && a.column == parsed.column)
                .map(|a| a.alias.clone())
                .ok_or_else(|| {
                    PipelineError::Config(
                        "HAVING 中的聚合表达式须与 SELECT 列表中的聚合一致".into(),
                    )
                })
        }
        other => Err(PipelineError::Config(format!(
            "unsupported HAVING expression: {other}"
        ))),
    }
}

fn validate_group_by_columns(
    items: &[PlannedSelectItem],
    group_exprs: &[String],
) -> Result<(), PipelineError> {
    if group_exprs.is_empty() {
        return Ok(());
    }
    for item in items {
        if let SelectExpr::Column(name) = &item.expr {
            if !group_exprs.iter().any(|g| g == name) {
                return Err(PipelineError::Config(format!(
                    "SELECT 列 '{name}' 必须出现在 GROUP BY 中"
                )));
            }
        }
    }
    Ok(())
}

fn transform_required_columns(transforms: &[TransformDef]) -> Vec<String> {
    use std::collections::HashSet;
    let mut cols = HashSet::new();
    for t in transforms {
        cols.insert(t.column.clone());
        collect_transform_arg_columns(&t.args, &mut cols);
        if let Some(actions) = &t.actions {
            for action in actions {
                collect_transform_arg_columns(&action.args, &mut cols);
            }
        }
    }
    cols.into_iter().collect()
}

fn collect_transform_arg_columns(args: &Option<HashMap<String, serde_yaml::Value>>, cols: &mut HashSet<String>) {
    let Some(args) = args else { return };
    if let Some(seq) = args.get("columns").and_then(|v| v.as_sequence()) {
        for v in seq {
            if let Some(s) = v.as_str() {
                cols.insert(s.to_string());
            }
        }
    }
}

fn sql_op(op: &sqlparser::ast::BinaryOperator) -> Result<String, PipelineError> {
    Ok(match op {
        sqlparser::ast::BinaryOperator::Eq => "eq",
        sqlparser::ast::BinaryOperator::NotEq => "neq",
        sqlparser::ast::BinaryOperator::Gt => "gt",
        sqlparser::ast::BinaryOperator::GtEq => "gte",
        sqlparser::ast::BinaryOperator::Lt => "lt",
        sqlparser::ast::BinaryOperator::LtEq => "lte",
        other => return Err(PipelineError::Config(format!("unsupported operator: {other}"))),
    }
    .into())
}

fn expr_to_yaml_value(expr: &SqlExpr) -> Result<serde_yaml::Value, PipelineError> {
    match expr {
        SqlExpr::Value(v) => Ok(match v {
            Value::Number(n, _) => {
                if let Ok(i) = n.parse::<i64>() {
                    serde_yaml::Value::Number(i.into())
                } else if let Ok(f) = n.parse::<f64>() {
                    serde_yaml::Value::Number(serde_yaml::Number::from(f))
                } else {
                    serde_yaml::Value::String(n.clone())
                }
            }
            Value::SingleQuotedString(s) | Value::DoubleQuotedString(s) => {
                serde_yaml::Value::String(s.clone())
            }
            Value::Boolean(b) => serde_yaml::Value::Bool(*b),
            Value::Null => serde_yaml::Value::Null,
            other => serde_yaml::Value::String(other.to_string()),
        }),
        SqlExpr::Identifier(i) => Ok(serde_yaml::Value::String(i.value.clone())),
        other => Err(PipelineError::Config(format!("unsupported literal: {other}"))),
    }
}

fn expr_to_column_name(expr: &SqlExpr) -> Result<String, PipelineError> {
    match expr {
        SqlExpr::Identifier(i) => Ok(i.value.clone()),
        SqlExpr::CompoundIdentifier(parts) => {
            Ok(parts.iter().map(|p| p.value.as_str()).collect::<Vec<_>>().join("."))
        }
        SqlExpr::Function(f) => {
            let fname = f.name.to_string().to_ascii_lowercase();
            Err(PipelineError::Config(format!(
                "expected column name, got {fname}(...); 嵌套函数请使用 explode(json_extract(col, '$.path'), ',') 等形式（函数名应为 explode，不是 explod）"
            )))
        }
        other => Err(PipelineError::Config(format!("expected column name, got {other}"))),
    }
}

fn expr_to_string(expr: &SqlExpr) -> Result<String, PipelineError> {
    match expr {
        SqlExpr::Value(v) => Ok(v.to_string()),
        SqlExpr::Identifier(i) => Ok(i.value.clone()),
        other => Ok(other.to_string()),
    }
}

fn object_name(name: &ObjectName) -> Result<String, PipelineError> {
    Ok(name.0.iter().map(|i| i.value.clone()).collect::<Vec<_>>().join("."))
}

fn looks_like_path(s: &str) -> bool {
    s.contains('/')
        || s.contains('\\')
        || s.ends_with(".csv")
        || s.ends_with(".parquet")
        || s.contains('*')
        || s.starts_with('\'')
}

#[cfg(test)]
mod select_function_tests {
    use super::plan_statement;
    use crate::session::ElephantSession;
    use crate::sql::engine::parser::parse_one_statement;
    use crate::sql::engine::SqlResult;
    use crate::sql::plan::LogicalPlan;

    fn fixture(name: &str) -> String {
        std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../tests/fixtures")
            .join(name)
            .to_string_lossy()
            .into_owned()
    }

    fn plan_for_select(session: &ElephantSession, sql: &str) -> LogicalPlan {
        use crate::sql::engine::sample_parse::strip_tablesample;
        let (clean, sample) = strip_tablesample(sql).expect("strip TABLESAMPLE");
        match plan_statement(session, parse_one_statement(&clean).unwrap(), sample).unwrap() {
            SqlResult::DataFrame(df) => df.plan().clone(),
            other => panic!("expected DataFrame, got {other:?}"),
        }
    }

    fn setup_orders(session: &ElephantSession) {
        let path = fixture("orders.csv");
        match plan_statement(
            session,
            parse_one_statement(&format!("CREATE TEMP TABLE orders OPTIONS(path='{path}')")).unwrap(),
            None,
        )
        .unwrap()
        {
            SqlResult::TableCreated { .. } => {}
            other => panic!("expected TableCreated, got {other:?}"),
        }
    }

    #[test]
    fn plan_count_one_maps_to_star() {
        let dir = tempfile::tempdir().expect("tempdir");
        let session = ElephantSession::builder()
            .workspace(dir.path())
            .build()
            .expect("session");
        setup_orders(&session);
        let plan = plan_for_select(&session, "SELECT count(1) AS n FROM orders");
        let LogicalPlan::Project { input, columns } = plan else {
            panic!("expected Project, got {plan:?}");
        };
        assert_eq!(columns, Some(vec!["n".to_string()]));
        let LogicalPlan::GroupBy {
            aggregations,
            keys,
            ..
        } = input.as_ref()
        else {
            panic!("expected GroupBy, got {:?}", input);
        };
        assert!(keys.is_empty());
        assert_eq!(aggregations.len(), 1);
        assert_eq!(aggregations[0].function, "count");
        assert_eq!(aggregations[0].column, "*");
        assert_eq!(aggregations[0].alias, "n");
    }

    #[test]
    fn plan_count_one_with_where_neq() {
        let dir = tempfile::tempdir().expect("tempdir");
        let session = ElephantSession::builder()
            .workspace(dir.path())
            .build()
            .expect("session");
        setup_orders(&session);
        let plan = plan_for_select(
            &session,
            "SELECT count(1) FROM orders WHERE customer != '北京客户'",
        );
        let LogicalPlan::Project { input, .. } = plan else {
            panic!("expected Project, got {plan:?}");
        };
        let LogicalPlan::GroupBy { input, aggregations, .. } = input.as_ref() else {
            panic!("expected GroupBy, got {:?}", input);
        };
        assert_eq!(aggregations[0].column, "*");
        let LogicalPlan::Filter { conditions, .. } = input.as_ref() else {
            panic!("expected Filter, got {:?}", input);
        };
        assert_eq!(conditions[0].column, "customer");
        assert_eq!(conditions[0].op, "neq");
    }

    #[test]
    fn plan_count_column_name_preserved() {
        let dir = tempfile::tempdir().expect("tempdir");
        let session = ElephantSession::builder()
            .workspace(dir.path())
            .build()
            .expect("session");
        setup_orders(&session);
        let plan = plan_for_select(
            &session,
            "SELECT count(order_id) AS n FROM orders GROUP BY customer",
        );
        let LogicalPlan::Project { input, .. } = plan else {
            panic!("expected Project, got {plan:?}");
        };
        let LogicalPlan::GroupBy { aggregations, .. } = input.as_ref() else {
            panic!("expected GroupBy, got {:?}", input);
        };
        assert_eq!(aggregations[0].function, "count");
        assert_eq!(aggregations[0].column, "order_id");
    }

    #[test]
    fn plan_sum_with_alias() {
        let dir = tempfile::tempdir().expect("tempdir");
        let session = ElephantSession::builder()
            .workspace(dir.path())
            .build()
            .expect("session");
        setup_orders(&session);
        let plan = plan_for_select(
            &session,
            "SELECT customer, sum(price) AS total FROM orders GROUP BY customer",
        );
        let LogicalPlan::Project { input, columns } = plan else {
            panic!("expected Project, got {plan:?}");
        };
        assert_eq!(
            columns,
            Some(vec!["customer".to_string(), "total".to_string()])
        );
        let LogicalPlan::GroupBy {
            aggregations, ..
        } = input.as_ref()
        else {
            panic!("expected GroupBy, got {:?}", input);
        };
        assert_eq!(aggregations.len(), 1);
        assert_eq!(aggregations[0].function, "sum");
        assert_eq!(aggregations[0].alias, "total");
    }

    #[test]
    fn plan_having_inserts_post_agg_filter() {
        let dir = tempfile::tempdir().expect("tempdir");
        let session = ElephantSession::builder()
            .workspace(dir.path())
            .build()
            .expect("session");
        setup_orders(&session);
        let plan = plan_for_select(
            &session,
            "SELECT customer, count(*) AS n FROM orders GROUP BY customer HAVING count(*) > 2",
        );
        let LogicalPlan::Project { input, .. } = plan else {
            panic!("expected Project, got {plan:?}");
        };
        let LogicalPlan::Filter { conditions, input } = input.as_ref() else {
            panic!("expected HAVING Filter, got {:?}", input);
        };
        assert_eq!(conditions.len(), 1);
        assert_eq!(conditions[0].column, "n");
        assert_eq!(conditions[0].op, "gt");
        assert!(matches!(input.as_ref(), LogicalPlan::GroupBy { .. }));
    }

    #[test]
    fn plan_where_in_list() {
        let dir = tempfile::tempdir().expect("tempdir");
        let session = ElephantSession::builder()
            .workspace(dir.path())
            .build()
            .expect("session");
        setup_orders(&session);
        let plan = plan_for_select(
            &session,
            "SELECT order_id FROM orders WHERE customer IN ('北京客户', '上海客户')",
        );
        let LogicalPlan::Project { input, .. } = plan else {
            panic!("expected Project, got {plan:?}");
        };
        let LogicalPlan::Filter { conditions, .. } = input.as_ref() else {
            panic!("expected Filter, got {:?}", input);
        };
        assert_eq!(conditions.len(), 1);
        assert_eq!(conditions[0].column, "customer");
        assert_eq!(conditions[0].op, "isin");
        assert_eq!(conditions[0].value.as_sequence().map(|s| s.len()), Some(2));
    }

    #[test]
    fn plan_where_in_subquery() {
        let dir = tempfile::tempdir().expect("tempdir");
        let session = ElephantSession::builder()
            .workspace(dir.path())
            .build()
            .expect("session");
        setup_orders(&session);
        match plan_statement(
            &session,
            parse_one_statement(
                "CREATE TEMP TABLE vip AS SELECT customer FROM orders WHERE customer = '北京客户'",
            )
            .unwrap(),
            None,
        )
        .unwrap()
        {
            SqlResult::TableCreated { .. } => {}
            other => panic!("expected TableCreated, got {other:?}"),
        }
        let plan = plan_for_select(
            &session,
            "SELECT order_id FROM orders WHERE customer IN (SELECT customer FROM vip)",
        );
        let LogicalPlan::Project { input, .. } = plan else {
            panic!("expected Project, got {plan:?}");
        };
        let LogicalPlan::InSubqueryFilter {
            column,
            subquery_column,
            negated,
            ..
        } = input.as_ref()
        else {
            panic!("expected InSubqueryFilter, got {:?}", input);
        };
        assert_eq!(column, "customer");
        assert_eq!(subquery_column, "customer");
        assert!(!negated);
    }

    #[test]
    fn plan_having_in_list() {
        let dir = tempfile::tempdir().expect("tempdir");
        let session = ElephantSession::builder()
            .workspace(dir.path())
            .build()
            .expect("session");
        setup_orders(&session);
        let plan = plan_for_select(
            &session,
            "SELECT customer, count(*) AS n FROM orders GROUP BY customer HAVING count(*) IN (1, 2, 3)",
        );
        let LogicalPlan::Project { input, .. } = plan else {
            panic!("expected Project, got {plan:?}");
        };
        let LogicalPlan::Filter { conditions, .. } = input.as_ref() else {
            panic!("expected HAVING Filter, got {:?}", input);
        };
        assert_eq!(conditions[0].column, "n");
        assert_eq!(conditions[0].op, "isin");
    }

    #[test]
    fn plan_scalar_upper() {
        let dir = tempfile::tempdir().expect("tempdir");
        let session = ElephantSession::builder()
            .workspace(dir.path())
            .build()
            .expect("session");
        setup_orders(&session);
        let plan = plan_for_select(&session, "SELECT upper(customer) AS u FROM orders");
        let LogicalPlan::Project { input, columns } = plan else {
            panic!("expected Project, got {plan:?}");
        };
        assert_eq!(columns, Some(vec!["u".to_string()]));
        let LogicalPlan::Transform { transforms, .. } = input.as_ref() else {
            panic!("expected Transform, got {:?}", input);
        };
        assert_eq!(transforms.len(), 1);
        assert_eq!(transforms[0].action, "uppercase");
        assert_eq!(transforms[0].column, "customer");
    }

    #[test]
    fn reject_mixed_agg_and_scalar() {
        let dir = tempfile::tempdir().expect("tempdir");
        let session = ElephantSession::builder()
            .workspace(dir.path())
            .build()
            .expect("session");
        setup_orders(&session);
        let err = plan_statement(
            &session,
            parse_one_statement(
                "SELECT upper(customer), count(*) FROM orders GROUP BY customer",
            )
            .unwrap(),
            None,
        )
        .unwrap_err();
        assert!(
            err.to_string().contains("混用聚合函数与标量函数"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn plan_json_extract() {
        let dir = tempfile::tempdir().expect("tempdir");
        let session = ElephantSession::builder()
            .workspace(dir.path())
            .build()
            .expect("session");
        setup_orders(&session);
        let plan = plan_for_select(
            &session,
            "SELECT json_extract(payload, '$.user.name') AS name FROM orders",
        );
        let LogicalPlan::Project { input, .. } = plan else {
            panic!("expected Project");
        };
        let LogicalPlan::Transform { transforms, .. } = input.as_ref() else {
            panic!("expected Transform");
        };
        assert_eq!(transforms[0].action, "json_extract");
        assert_eq!(
            transforms[0].args.as_ref().and_then(|a| a.get("path")).and_then(|v| v.as_str()),
            Some("$.user.name")
        );
    }

    #[test]
    fn plan_nested_explode_json_extract() {
        let dir = tempfile::tempdir().expect("tempdir");
        let session = ElephantSession::builder()
            .workspace(dir.path())
            .build()
            .expect("session");
        setup_orders(&session);
        let plan = plan_for_select(
            &session,
            "SELECT explode(json_extract(payload, '$.phonemd5s'), ',') AS md5 FROM orders",
        );
        let LogicalPlan::Project { input, columns } = plan else {
            panic!("expected Project");
        };
        assert_eq!(columns, Some(vec!["md5".to_string()]));
        let LogicalPlan::Transform { transforms, .. } = input.as_ref() else {
            panic!("expected Transform");
        };
        let t = &transforms[0];
        assert_eq!(t.column, "payload");
        assert_eq!(t.alias.as_deref(), Some("md5"));
        let actions = t.actions.as_ref().expect("expected actions pipeline");
        assert_eq!(actions.len(), 2);
        assert_eq!(actions[0].action, "json_extract");
        assert_eq!(
            actions[0]
                .args
                .as_ref()
                .and_then(|a| a.get("path"))
                .and_then(|v| v.as_str()),
            Some("$.phonemd5s")
        );
        assert_eq!(actions[1].action, "explode");
        assert_eq!(
            actions[1]
                .args
                .as_ref()
                .and_then(|a| a.get("delimiter"))
                .and_then(|v| v.as_str()),
            Some(",")
        );
    }

    #[test]
    fn plan_explod_typo_alias() {
        let dir = tempfile::tempdir().expect("tempdir");
        let session = ElephantSession::builder()
            .workspace(dir.path())
            .build()
            .expect("session");
        setup_orders(&session);
        let plan = plan_for_select(
            &session,
            "SELECT explod(json_extract(payload, '$.phonemd5s'), ',') AS md5 FROM orders",
        );
        let LogicalPlan::Project { input, .. } = plan else {
            panic!("expected Project");
        };
        let LogicalPlan::Transform { transforms, .. } = input.as_ref() else {
            panic!("expected Transform");
        };
        assert_eq!(transforms[0].actions.as_ref().map(|a| a.len()), Some(2));
    }

    #[test]
    fn reject_multiple_row_expanding_functions() {
        let dir = tempfile::tempdir().expect("tempdir");
        let session = ElephantSession::builder()
            .workspace(dir.path())
            .build()
            .expect("session");
        setup_orders(&session);
        let err = plan_statement(
            &session,
            parse_one_statement(
                "SELECT json_explode(payload, '$.items'), explode(payload, ',') FROM orders",
            )
            .unwrap(),
            None,
        )
        .unwrap_err();
        assert!(
            err.to_string().contains("多个行展开函数"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn plan_tablesample_rows() {
        let dir = tempfile::tempdir().expect("tempdir");
        let session = ElephantSession::builder()
            .workspace(dir.path())
            .build()
            .expect("session");
        setup_orders(&session);
        let plan = plan_for_select(&session, "SELECT order_id FROM orders TABLESAMPLE (5 ROWS)");
        match plan {
            LogicalPlan::Project { input, .. } => match input.as_ref() {
                LogicalPlan::Sample { n, fraction, .. } => {
                    assert_eq!(*n, Some(5));
                    assert!(fraction.is_none());
                }
                other => panic!("expected Sample under project, got {other:?}"),
            },
            other => panic!("expected Project, got {other:?}"),
        }
    }

    #[test]
    fn plan_select_literal_with_as_alias() {
        let dir = tempfile::tempdir().expect("tempdir");
        let session = ElephantSession::builder()
            .workspace(dir.path())
            .build()
            .expect("session");
        setup_orders(&session);
        let plan = plan_for_select(&session, "SELECT 'aa' AS bb, customer FROM orders");
        let LogicalPlan::Project { input, columns } = plan else {
            panic!("expected Project, got {plan:?}");
        };
        assert_eq!(columns, Some(vec!["bb".to_string(), "customer".to_string()]));
        let LogicalPlan::WithColumns { expressions, input: _ } = input.as_ref() else {
            panic!("expected WithColumns, got {:?}", input);
        };
        assert_eq!(expressions.len(), 1);
        assert_eq!(expressions[0].alias, "bb");
        assert_eq!(expressions[0].value.as_ref().and_then(|v| v.as_str()), Some("aa"));
    }

    #[test]
    fn plan_select_literal_implicit_alias() {
        let dir = tempfile::tempdir().expect("tempdir");
        let session = ElephantSession::builder()
            .workspace(dir.path())
            .build()
            .expect("session");
        setup_orders(&session);
        let plan = plan_for_select(&session, "SELECT 'aa' bb, customer FROM orders");
        let LogicalPlan::Project { input, columns } = plan else {
            panic!("expected Project, got {plan:?}");
        };
        assert_eq!(columns, Some(vec!["bb".to_string(), "customer".to_string()]));
        let LogicalPlan::WithColumns { expressions, .. } = input.as_ref() else {
            panic!("expected WithColumns under Project, got {:?}", input);
        };
        assert_eq!(expressions[0].alias, "bb");
    }
}

#[cfg(test)]
mod create_table_options_tests {
    use sqlparser::ast::Statement;

    use super::create_table_options_path;
    use super::parse_create_table_options;
    use super::parse_glob_columns;
    use super::plan_statement;
    use crate::session::ElephantSession;
    use elephant_common::config::GlobColumnsSpec;
    use crate::sql::engine::parser::parse_one_statement;
    use crate::sql::engine::SqlResult;

    fn parse_create(sql: &str) -> sqlparser::ast::CreateTable {
        match parse_one_statement(sql).unwrap() {
            Statement::CreateTable(c) => c,
            other => panic!("expected CreateTable, got {other:?}"),
        }
    }

    fn fixture(name: &str) -> String {
        std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../tests/fixtures")
            .join(name)
            .to_string_lossy()
            .into_owned()
    }

    #[test]
    fn options_uppercase_path_key() {
        let create = parse_create("CREATE TABLE log OPTIONS(PATH='input/export.csv')");
        assert_eq!(
            create_table_options_path(&create).as_deref(),
            Some("input/export.csv")
        );
    }

    #[test]
    fn options_lowercase_path_key() {
        let create = parse_create("CREATE TABLE t OPTIONS(path='data/orders.csv')");
        assert_eq!(
            create_table_options_path(&create).as_deref(),
            Some("data/orders.csv")
        );
        let opts = parse_create_table_options(&create).unwrap().unwrap();
        assert!(opts.has_header);
        assert_eq!(opts.separator, ",");
        assert!(opts.column_names.is_none());
    }

    #[test]
    fn options_no_header_with_column_names() {
        let create = parse_create(
            "CREATE TABLE t OPTIONS(path='data/a.csv', has_header='false', column_names='name,age,salary')",
        );
        let opts = parse_create_table_options(&create).unwrap().unwrap();
        assert!(!opts.has_header);
        assert_eq!(opts.column_names.as_ref().map(|v| v.as_slice()), Some(["name".into(), "age".into(), "salary".into()].as_slice()));
    }

    #[test]
    fn options_no_header_without_column_names_errors() {
        let create = parse_create(
            "CREATE TABLE t OPTIONS(path='data/a.csv', has_header='false')",
        );
        let err = parse_create_table_options(&create).unwrap_err();
        assert!(
            err.to_string().contains("column_names"),
            "unexpected: {err}"
        );
    }

    #[test]
    fn options_separator_pipe() {
        let create = parse_create(
            "CREATE TABLE t OPTIONS(path='data/a.csv', separator='|')",
        );
        let opts = parse_create_table_options(&create).unwrap().unwrap();
        assert_eq!(opts.separator, "|");
    }

    #[test]
    fn options_glob_columns_sequential() {
        let create = parse_create(
            "CREATE TABLE t OPTIONS(path='data/*/part_*.csv', glob_columns='dir,part_id')",
        );
        let opts = parse_create_table_options(&create).unwrap().unwrap();
        assert_eq!(
            opts.glob_columns,
            Some(GlobColumnsSpec::Sequential(vec![
                "dir".into(),
                "part_id".into()
            ]))
        );
    }

    #[test]
    fn options_glob_columns_indexed() {
        let create = parse_create(
            "CREATE TABLE t OPTIONS(path='data/*/part_*.csv', glob_columns='0:dir,2:part_id')",
        );
        let opts = parse_create_table_options(&create).unwrap().unwrap();
        assert_eq!(
            opts.glob_columns,
            Some(GlobColumnsSpec::Indexed(vec![
                (0, "dir".into()),
                (2, "part_id".into())
            ]))
        );
    }

    #[test]
    fn options_glob_columns_true() {
        let create = parse_create(
            "CREATE TABLE t OPTIONS(path='data/*.csv', glob_columns=true)",
        );
        let opts = parse_create_table_options(&create).unwrap().unwrap();
        assert_eq!(opts.glob_columns, Some(GlobColumnsSpec::All));
    }

    #[test]
    fn parse_glob_columns_rejects_mixed_format() {
        let err = parse_glob_columns("suffix,0:part").unwrap_err();
        assert!(err.to_string().contains("mix"));
    }

    #[test]
    fn options_glob_columns_without_wildcard_path_errors() {
        let create = parse_create(
            "CREATE TABLE t OPTIONS(path='data/orders.csv', glob_columns='suffix')",
        );
        let err = parse_create_table_options(&create).unwrap_err();
        assert!(err.to_string().contains("glob_columns"));
    }

    #[test]
    fn options_no_header_csv_import_and_select() {
        let dir = tempfile::tempdir().expect("tempdir");
        let session = ElephantSession::builder()
            .workspace(dir.path())
            .build()
            .expect("session");
        let path = fixture("no_header.csv");
        match plan_statement(
            &session,
            parse_one_statement(&format!(
                "CREATE TEMP TABLE no_header OPTIONS(path='{path}', has_header='false', column_names='name,age,salary')"
            ))
            .unwrap(),
            None,
        )
        .unwrap()
        {
            SqlResult::TableCreated { .. } => {}
            other => panic!("expected TableCreated, got {other:?}"),
        }
        match plan_statement(
            &session,
            parse_one_statement("SELECT name, age FROM no_header LIMIT 2").unwrap(),
            None,
        )
        .unwrap()
        {
            SqlResult::DataFrame(df) => {
                let preview = df.collect_preview().unwrap();
                assert_eq!(preview.file_set.row_count().unwrap(), 2);
            }
            other => panic!("expected DataFrame, got {other:?}"),
        }
    }

    #[test]
    fn select_from_path_rejected() {
        let dir = tempfile::tempdir().expect("tempdir");
        let session = ElephantSession::builder()
            .workspace(dir.path())
            .build()
            .expect("session");
        let path = fixture("orders.csv");
        let err = plan_statement(
            &session,
            parse_one_statement(&format!("SELECT * FROM '{path}'")).unwrap(),
            None,
        )
        .unwrap_err();
        assert!(
            err.to_string().contains("不支持在 FROM 中直接读取文件路径"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn select_from_table_ok() {
        let dir = tempfile::tempdir().expect("tempdir");
        let session = ElephantSession::builder()
            .workspace(dir.path())
            .build()
            .expect("session");
        let path = fixture("orders.csv");
        match plan_statement(
            &session,
            parse_one_statement(&format!("CREATE TEMP TABLE orders OPTIONS(path='{path}')")).unwrap(),
            None,
        )
        .unwrap()
        {
            SqlResult::TableCreated { .. } => {}
            other => panic!("expected TableCreated, got {other:?}"),
        }
        match plan_statement(
            &session,
            parse_one_statement("SELECT * FROM orders LIMIT 5").unwrap(),
            None,
        )
        .unwrap()
        {
            SqlResult::DataFrame(_) => {}
            other => panic!("expected DataFrame, got {other:?}"),
        }
    }

    #[test]
    fn create_table_options_select_parses_with_and_without_as() {
        for sql in [
            "CREATE TABLE out OPTIONS(path='/tmp/out.csv') AS SELECT * FROM orders",
            "CREATE TABLE out OPTIONS(path='/tmp/out.csv') SELECT order_id FROM orders",
        ] {
            let create = parse_create(sql);
            assert!(
                create.query.is_some(),
                "expected query in CREATE TABLE for: {sql}"
            );
            assert_eq!(
                create_table_options_path(&create).as_deref(),
                Some("/tmp/out.csv")
            );
        }
    }

    #[test]
    fn create_table_options_select_exports_csv() {
        let dir = tempfile::tempdir().expect("tempdir");
        let session = ElephantSession::builder()
            .workspace(dir.path())
            .build()
            .expect("session");
        let src = fixture("orders.csv");
        session
            .sql(&format!("CREATE TEMP TABLE orders OPTIONS(path='{src}')"))
            .unwrap();

        let out = dir.path().join("exported.csv");
        let sql = format!(
            "CREATE TABLE out OPTIONS(path='{}') SELECT order_id, customer FROM orders LIMIT 5",
            out.display()
        );
        match session.sql(&sql).unwrap() {
            SqlResult::Exported {
                name,
                path,
                format,
                row_count,
            } => {
                assert_eq!(name, "out");
                assert_eq!(path, out.to_string_lossy());
                assert_eq!(format, "csv");
                assert_eq!(row_count, 5);
            }
            other => panic!("expected Exported, got {other:?}"),
        }
        assert!(out.is_file());
        let content = std::fs::read_to_string(&out).expect("read export");
        let lines: Vec<_> = content.lines().filter(|l| !l.is_empty()).collect();
        assert_eq!(lines.len(), 6, "header + 5 rows");
        assert!(!session.list_tables().contains(&"out".to_string()));
    }

    #[test]
    fn create_table_options_select_exports_parquet() {
        let dir = tempfile::tempdir().expect("tempdir");
        let session = ElephantSession::builder()
            .workspace(dir.path())
            .build()
            .expect("session");
        let src = fixture("orders.csv");
        session
            .sql(&format!("CREATE TEMP TABLE orders OPTIONS(path='{src}')"))
            .unwrap();

        let out = dir.path().join("exported.parquet");
        let sql = format!(
            "CREATE TABLE out OPTIONS(path='{}') AS SELECT order_id FROM orders LIMIT 3",
            out.display()
        );
        match session.sql(&sql).unwrap() {
            SqlResult::Exported { format, row_count, .. } => {
                assert_eq!(format, "parquet");
                assert_eq!(row_count, 3);
            }
            other => panic!("expected Exported, got {other:?}"),
        }
        assert!(out.is_file());
        let file = std::fs::File::open(&out).expect("open parquet");
        let reader = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(file)
            .expect("parquet reader")
            .build()
            .expect("build reader");
        let rows: usize = reader.map(|b| b.expect("batch").num_rows()).sum();
        assert_eq!(rows, 3);
    }

    #[test]
    fn create_table_options_select_rejects_invalid_extension() {
        let dir = tempfile::tempdir().expect("tempdir");
        let session = ElephantSession::builder()
            .workspace(dir.path())
            .build()
            .expect("session");
        let src = fixture("orders.csv");
        session
            .sql(&format!("CREATE TEMP TABLE orders OPTIONS(path='{src}')"))
            .unwrap();

        let err = session
            .sql(
                "CREATE TABLE out OPTIONS(path='/tmp/out.json') SELECT * FROM orders LIMIT 1",
            )
            .unwrap_err();
        assert!(
            err.to_string().contains("unsupported export format"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn create_table_as_select_still_registers_without_options_path() {
        let dir = tempfile::tempdir().expect("tempdir");
        let session = ElephantSession::builder()
            .workspace(dir.path())
            .build()
            .expect("session");
        let src = fixture("orders.csv");
        session
            .sql(&format!("CREATE TEMP TABLE orders OPTIONS(path='{src}')"))
            .unwrap();

        match session
            .sql("CREATE TABLE copied AS SELECT order_id FROM orders LIMIT 4")
            .unwrap()
        {
            SqlResult::TableCreated { name, row_count, .. } => {
                assert_eq!(name, "copied");
                assert_eq!(row_count, 4);
            }
            other => panic!("expected TableCreated, got {other:?}"),
        }
        assert!(session.list_tables().contains(&"copied".to_string()));
    }
}
