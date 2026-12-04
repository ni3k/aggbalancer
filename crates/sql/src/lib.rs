//! Hand-written SQL front-end for the v0 aggbalancer subset.
//!
//! The crate has three stages:
//!
//! 1. [`parse`] tokenizes and parses one or more `CREATE STREAM` / `CREATE VIEW`
//!    statements into the AST in [`ast`].
//! 2. [`Catalog`] collects stream schemas, usually from the parsed statements.
//! 3. [`compile_view`] type-checks a view and lowers it to an
//!    [`aggbalancer_plan::CompiledPlan`].
//!
//! Nothing in this crate executes SQL or touches the engine. Every error is a
//! [`SqlError`] carrying a byte offset, line and column; malformed input does
//! not panic.
//!
//! ```
//! use aggbalancer_sql::{Catalog, Statement, compile_view, parse};
//!
//! let sql = "\
//! CREATE STREAM requests (route STRING, latency_ms DOUBLE, ts TIMESTAMP);
//! CREATE VIEW slow_routes AS
//! SELECT route, count(*), avg(latency_ms), max(latency_ms)
//! FROM requests
//! WHERE latency_ms > 100
//! GROUP BY route, TUMBLE(ts, INTERVAL '1' MINUTE);";
//!
//! let statements = parse(sql).expect("valid SQL");
//! let catalog = Catalog::from_statements(&statements);
//! let view = match &statements[1] {
//!     Statement::CreateView(view) => view,
//!     _ => unreachable!(),
//! };
//! let plan = compile_view(view, &catalog).expect("valid view");
//! assert_eq!(plan.source_stream(), "requests");
//! assert_eq!(plan.window().map(|window| window.size_ms()), Some(60_000));
//! ```

pub mod ast;
mod compile;
mod error;
mod lexer;
mod location;
mod parser;
pub mod schema;

pub use ast::{
    AggregateArg, AggregateCall, BinaryOp, CreateStream, CreateView, Expr, ExprKind, GroupItem,
    SelectExpr, SelectItem, Statement, Tumble, UnaryOp,
};
pub use compile::{
    aggregate_output_name, compile_view, compile_view_with_schema, expression_output_name,
};
pub use error::SqlError;
pub use location::Location;
pub use schema::{Catalog, Column, ColumnType, Schema};

/// Re-exported for callers inspecting [`AggregateCall::function`].
pub use aggbalancer_plan::AggregateFunc;
/// Re-exported for callers inspecting [`ExprKind::Function`].
pub use aggbalancer_plan::StringFunction;

/// Parse zero or more SQL statements.
///
/// Statements are separated by semicolons. The final semicolon is optional.
/// Empty input and comment-only input return an empty vector.
pub fn parse(source: &str) -> Result<Vec<Statement>, SqlError> {
    parser::parse_source(source)
}
