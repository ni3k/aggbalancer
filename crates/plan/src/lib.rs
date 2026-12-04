//! Plan representation and event-time execution engine.
//!
//! The engine executes only compiled plans. SQL (issue #13) is expected to act
//! as a front-end that builds the same [`Plan`] tree through [`PlanBuilder`].
//!
//! Layout of this crate:
//!
//! - [`Value`] is the dynamic value type used by events, expressions and
//!   accumulators.
//! - [`Accumulator`] implements the five v0 aggregates. Merging is exact and
//!   therefore associative and commutative, including floating-point sums.
//! - [`Expr`] is the pure scalar expression language.
//! - [`Plan`] / [`CompiledPlan`] are the plan tree and its validated form.
//! - [`Engine`] performs event-time tumbling-window aggregation and exposes a
//!   deterministic snapshot/restore API.

pub mod accumulator;
pub mod codec;
pub mod engine;
pub mod error;
pub mod expr;
pub mod plan;
pub mod value;

pub use accumulator::{Accumulator, AccumulatorKind};
pub use engine::{Engine, Event, OutputRow};
pub use error::{PlanError, Result};
pub use expr::{BinaryOp, Expr, Row, StringFunction};
pub use plan::{
    Aggregate, AggregateFunc, AggregateSpec, CompiledPlan, GroupKey, NamedExpr, Plan, PlanBuilder,
    Sink, Source, WindowSpec, compile_plan,
};
pub use value::Value;
