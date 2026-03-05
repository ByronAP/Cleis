//! CQL — Cleis Query Language.
//!
//! A SQL-like query layer for Cleis. Supports `GET`, `SET`, `DELETE`,
//! `SELECT … FROM … WHERE`, `CREATE INDEX`, and `DROP INDEX`. The pipeline
//! flows: [`lex`] → [`parse`] → [`plan`] → [`execute`].

pub mod ast;
pub mod executor;
pub mod lexer;
pub mod parser;
pub mod planner;

pub use ast::{
    CompOp, CqlIndexType, CreateIndexStmt, DeleteStmt, Expr, FieldList, FieldPath, GetStmt,
    LiteralValue, OrderBy, SelectStmt, SetStmt, Statement,
};
pub use executor::{ResultRow, execute};
pub use lexer::{SpannedToken, Token, lex};
pub use parser::parse;
pub use planner::{IndexInfo, PlanNode, plan};
