//! with_columns 操作：通过表达式计算新列。
//!
//! 支持简单的算术表达式：
//! - 列引用：`col_name`
//! - 字面量：`42`, `3.14`
//! - 二元运算：`expr1 + expr2`, `expr1 - expr2`, `expr1 * expr2`, `expr1 / expr2`
//! - 括号分组：`(expr1 + expr2) * expr3`

use polars::prelude::*;
use std::str::FromStr;

use elephant_interface::config::Step;
use crate::context::{ExecutionContext, Dataset};
use elephant_interface::error::PipelineError;

/// AST 节点。
#[derive(Debug, Clone)]
enum Ast {
    Lit(f64),
    Str(String),
    Col(String),
    Neg(Box<Ast>),
    Binary {
        left: Box<Ast>,
        op: BinOp,
        right: Box<Ast>,
    },
}

#[derive(Debug, Clone, Copy)]
enum BinOp {
    Add,
    Sub,
    Mul,
    Div,
}

/// 简易表达式解析器（递归下降）。
fn parse_expr(input: &str) -> Result<Ast, PipelineError> {
    let tokens = tokenize(input);
    let (ast, pos) = parse_add_sub(&tokens, 0)?;
    if pos != tokens.len() {
        return Err(PipelineError::Expression(format!(
            "表达式解析未完成，剩余 tokens: {:?}",
            &tokens[pos..]
        )));
    }
    Ok(ast)
}

/// Token 类型。
#[derive(Debug, Clone)]
enum Token {
    Number(f64),
    Str(String),
    Ident(String),
    Op(char),
    LParen,
    RParen,
}

fn tokenize(input: &str) -> Vec<Token> {
    let mut tokens = Vec::new();
    let mut chars = input.chars().peekable();

    while let Some(&ch) = chars.peek() {
        match ch {
            ' ' | '\t' | '\n' => {
                chars.next();
            }
            '(' => {
                tokens.push(Token::LParen);
                chars.next();
            }
            ')' => {
                tokens.push(Token::RParen);
                chars.next();
            }
            '+' | '-' | '*' | '/' => {
                tokens.push(Token::Op(ch));
                chars.next();
            }
            '"' => {
                chars.next(); // skip opening quote
                let mut s = String::new();
                while let Some(&c) = chars.peek() {
                    if c == '"' { chars.next(); break; }
                    s.push(c);
                    chars.next();
                }
                tokens.push(Token::Str(s));
            }
            '0'..='9' | '.' => {
                let mut num_str = String::new();
                while let Some(&c) = chars.peek() {
                    if c.is_ascii_digit() || c == '.' {
                        num_str.push(c);
                        chars.next();
                    } else {
                        break;
                    }
                }
                let num = f64::from_str(&num_str).unwrap_or(0.0);
                tokens.push(Token::Number(num));
            }
            'a'..='z' | 'A'..='Z' | '_' => {
                let mut ident = String::new();
                while let Some(&c) = chars.peek() {
                    if c.is_alphanumeric() || c == '_' {
                        ident.push(c);
                        chars.next();
                    } else {
                        break;
                    }
                }
                tokens.push(Token::Ident(ident));
            }
            _ => {
                // 跳过未知字符
                chars.next();
            }
        }
    }

    tokens
}

fn parse_add_sub(tokens: &[Token], pos: usize) -> Result<(Ast, usize), PipelineError> {
    let (mut left, mut pos) = parse_mul_div(tokens, pos)?;

    while pos < tokens.len() {
        match &tokens[pos] {
            Token::Op('+') => {
                let (right, new_pos) = parse_mul_div(tokens, pos + 1)?;
                left = Ast::Binary {
                    left: Box::new(left),
                    op: BinOp::Add,
                    right: Box::new(right),
                };
                pos = new_pos;
            }
            Token::Op('-') => {
                let (right, new_pos) = parse_mul_div(tokens, pos + 1)?;
                left = Ast::Binary {
                    left: Box::new(left),
                    op: BinOp::Sub,
                    right: Box::new(right),
                };
                pos = new_pos;
            }
            _ => break,
        }
    }

    Ok((left, pos))
}

fn parse_mul_div(tokens: &[Token], pos: usize) -> Result<(Ast, usize), PipelineError> {
    let (mut left, mut pos) = parse_atom(tokens, pos)?;

    while pos < tokens.len() {
        match &tokens[pos] {
            Token::Op('*') => {
                let (right, new_pos) = parse_atom(tokens, pos + 1)?;
                left = Ast::Binary {
                    left: Box::new(left),
                    op: BinOp::Mul,
                    right: Box::new(right),
                };
                pos = new_pos;
            }
            Token::Op('/') => {
                let (right, new_pos) = parse_atom(tokens, pos + 1)?;
                left = Ast::Binary {
                    left: Box::new(left),
                    op: BinOp::Div,
                    right: Box::new(right),
                };
                pos = new_pos;
            }
            _ => break,
        }
    }

    Ok((left, pos))
}

fn parse_atom(tokens: &[Token], pos: usize) -> Result<(Ast, usize), PipelineError> {
    if pos >= tokens.len() {
        return Err(PipelineError::Expression("意外结束".into()));
    }

    // unary minus: -expr
    if matches!(&tokens[pos], Token::Op('-')) {
        let (inner, new_pos) = parse_atom(tokens, pos + 1)?;
        return Ok((Ast::Neg(Box::new(inner)), new_pos));
    }

    match &tokens[pos] {
        Token::Number(n) => Ok((Ast::Lit(*n), pos + 1)),
        Token::Str(s) => Ok((Ast::Str(s.clone()), pos + 1)),
        Token::Ident(name) => Ok((Ast::Col(name.clone()), pos + 1)),
        Token::LParen => {
            let (inner, new_pos) = parse_add_sub(tokens, pos + 1)?;
            if new_pos < tokens.len() && matches!(tokens[new_pos], Token::RParen) {
                Ok((inner, new_pos + 1))
            } else {
                Err(PipelineError::Expression("缺少右括号".into()))
            }
        }
        _ => Err(PipelineError::Expression(format!(
            "意外的 token: {:?}",
            tokens[pos]
        ))),
    }
}

/// 将 AST 转换为 Polars Expr。
fn ast_to_expr(ast: &Ast) -> Expr {
    match ast {
        Ast::Lit(n) => lit(*n),
        Ast::Str(s) => lit(PlSmallStr::from(s.as_str())),
        Ast::Col(name) => col(name.as_str()),
        Ast::Neg(inner) => ast_to_expr(inner) * lit(-1.0_f64),
        Ast::Binary { left, op, right } => {
            let l = ast_to_expr(left);
            let r = ast_to_expr(right);
            match op {
                BinOp::Add => l + r,
                BinOp::Sub => l - r,
                BinOp::Mul => l * r,
                BinOp::Div => l / r,
            }
        }
    }
}

/// 执行 with_columns 操作步骤。
pub fn execute(step: &Step, ctx: &mut dyn ExecutionContext) -> Result<(), PipelineError> {
    let expressions = step
        .expressions
        .as_ref()
        .ok_or_else(|| PipelineError::MissingField(
            "with_columns 操作缺少 expressions 字段".into(),
        ))?;

    let input = ctx.resolve_input(step.input.as_deref())?;

    let mut extra_exprs: Vec<Expr> = Vec::new();
    for expr_def in expressions {
        let polars_expr = if let Some(ref val) = expr_def.value {
            // 优先使用 value 常量
            let lit_expr = elephant_interface::types::yaml_value_to_lit(val);
            lit_expr.alias(expr_def.alias.as_str())
        } else {
            let ast = parse_expr(&expr_def.expr)?;
            ast_to_expr(&ast).alias(expr_def.alias.as_str())
        };
        extra_exprs.push(polars_expr);
    }

    match input {
        Dataset::Eager(df) => {
            let result = df
                .clone()
                .lazy()
                .with_columns(&extra_exprs)
                .collect()?;
            let alias = step.alias.clone().unwrap_or_else(|| "extended".into());
            eprintln!("    添加计算列后: {} 列", result.width());
            ctx.store(alias, Dataset::Eager(result));
        }
        Dataset::Lazy(lf) => {
            let result = lf.clone().with_columns(&extra_exprs);
            let alias = step.alias.clone().unwrap_or_else(|| "extended".into());
            ctx.store(alias, Dataset::Lazy(result));
        }
    }

    Ok(())
}
