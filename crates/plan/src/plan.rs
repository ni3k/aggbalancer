//! Plan tree, builder and validation.
//!
//! A plan is the fixed v0 shape:
//!
//! ```text
//! Source(stream) -> Transform(exprs) -> Filter(expr)
//!                -> Window(Tumbling { size_ms }) -> Aggregate(keys, specs) -> Sink(view)
//! ```
//!
//! Every stage except `source` and `sink` is optional, but the stages that are
//! present must be consistent:
//!
//! - `aggregate` requires `window`, and `window` requires `aggregate`;
//! - window size must be positive;
//! - transform names and result-column names must be non-empty and unique;
//! - `sum`, `min`, `max` and `avg` require an input expression.
//!
//! [`Plan::compile`] performs those checks and returns a [`CompiledPlan`].
//! [`crate::Engine`] accepts only a `CompiledPlan`, so invalid shapes cannot
//! reach execution.

use std::collections::BTreeSet;

use crate::error::{PlanError, Result};
use crate::expr::{Expr, Row};
use crate::value::Value;

/// Source stage.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Source {
    /// Stream name.
    pub stream: String,
}

impl Source {
    /// Create a source for a stream.
    pub fn new(stream: impl Into<String>) -> Self {
        Self {
            stream: stream.into(),
        }
    }
}

/// A named transform expression. The output is appended to the row (or
/// overwrites an existing column of the same name) before the next transform.
#[derive(Clone, Debug, PartialEq)]
pub struct NamedExpr {
    /// Output column name.
    pub name: String,
    /// Expression to evaluate.
    pub expr: Expr,
}

impl NamedExpr {
    /// Create a named transform.
    pub fn new(name: impl Into<String>, expr: Expr) -> Self {
        Self {
            name: name.into(),
            expr,
        }
    }
}

/// Tumbling window specification.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WindowSpec {
    /// Fixed-size, non-overlapping event-time windows.
    Tumbling {
        /// Window size in milliseconds. Must be greater than zero.
        size_ms: i64,
    },
}

impl WindowSpec {
    /// Create a tumbling window.
    pub const fn tumbling(size_ms: i64) -> Self {
        Self::Tumbling { size_ms }
    }

    /// Window size in milliseconds.
    pub const fn size_ms(self) -> i64 {
        match self {
            Self::Tumbling { size_ms } => size_ms,
        }
    }
}

/// A group key output.
#[derive(Clone, Debug, PartialEq)]
pub struct GroupKey {
    /// Output column name in the result row.
    pub output: String,
    /// Expression evaluated against the transformed/filtered row.
    pub expr: Expr,
}

impl GroupKey {
    /// Create a group key.
    pub fn new(output: impl Into<String>, expr: Expr) -> Self {
        Self {
            output: output.into(),
            expr,
        }
    }
}

/// Aggregate functions available in v0.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum AggregateFunc {
    /// `count(...)`.
    Count,
    /// `sum(...)`.
    Sum,
    /// `min(...)`.
    Min,
    /// `max(...)`.
    Max,
    /// `avg(...)`.
    Avg,
}

impl AggregateFunc {
    /// Stable name used in plans and error messages.
    pub const fn name(self) -> &'static str {
        match self {
            Self::Count => "count",
            Self::Sum => "sum",
            Self::Min => "min",
            Self::Max => "max",
            Self::Avg => "avg",
        }
    }
}

/// One aggregate output.
#[derive(Clone, Debug, PartialEq)]
pub struct AggregateSpec {
    /// Output column name in the result row.
    pub output: String,
    /// Aggregate function.
    pub function: AggregateFunc,
    /// Input expression. `None` is only legal for `count` and means `count(*)`.
    pub input: Option<Expr>,
}

impl AggregateSpec {
    /// Create an aggregate specification explicitly.
    pub fn new(output: impl Into<String>, function: AggregateFunc, input: Option<Expr>) -> Self {
        Self {
            output: output.into(),
            function,
            input,
        }
    }

    /// `count(*)`, implemented as counting a literal non-null value.
    pub fn count_all(output: impl Into<String>) -> Self {
        Self {
            output: output.into(),
            function: AggregateFunc::Count,
            input: Some(Expr::Literal(Value::Int(1))),
        }
    }

    /// `count(expr)`.
    pub fn count(output: impl Into<String>, input: Expr) -> Self {
        Self {
            output: output.into(),
            function: AggregateFunc::Count,
            input: Some(input),
        }
    }

    /// `sum(expr)`.
    pub fn sum(output: impl Into<String>, input: Expr) -> Self {
        Self {
            output: output.into(),
            function: AggregateFunc::Sum,
            input: Some(input),
        }
    }

    /// `min(expr)`.
    pub fn min(output: impl Into<String>, input: Expr) -> Self {
        Self {
            output: output.into(),
            function: AggregateFunc::Min,
            input: Some(input),
        }
    }

    /// `max(expr)`.
    pub fn max(output: impl Into<String>, input: Expr) -> Self {
        Self {
            output: output.into(),
            function: AggregateFunc::Max,
            input: Some(input),
        }
    }

    /// `avg(expr)`.
    pub fn avg(output: impl Into<String>, input: Expr) -> Self {
        Self {
            output: output.into(),
            function: AggregateFunc::Avg,
            input: Some(input),
        }
    }
}

/// Aggregate stage.
#[derive(Clone, Debug, PartialEq)]
pub struct Aggregate {
    /// Group keys, in output order.
    pub group_keys: Vec<GroupKey>,
    /// Aggregate outputs, in output order.
    pub aggregates: Vec<AggregateSpec>,
}

impl Aggregate {
    /// Create an aggregate stage.
    pub fn new(group_keys: Vec<GroupKey>, aggregates: Vec<AggregateSpec>) -> Self {
        Self {
            group_keys,
            aggregates,
        }
    }
}

/// Sink stage.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Sink {
    /// Result view name.
    pub view: String,
}

impl Sink {
    /// Create a sink for a view.
    pub fn new(view: impl Into<String>) -> Self {
        Self { view: view.into() }
    }
}

/// A plan tree. Construct it with [`PlanBuilder`] or the fields directly, then
/// call [`Plan::compile`].
#[derive(Clone, Debug, PartialEq)]
pub struct Plan {
    /// Source stream.
    pub source: Source,
    /// Transform expressions, evaluated in order.
    pub transforms: Vec<NamedExpr>,
    /// Optional filter before windowing.
    pub filter: Option<Expr>,
    /// Optional tumbling window.
    pub window: Option<WindowSpec>,
    /// Optional aggregate stage.
    pub aggregate: Option<Aggregate>,
    /// Result sink.
    pub sink: Sink,
    /// Allowed event-time lateness in milliseconds. Must be non-negative.
    pub allowed_lateness_ms: i64,
}

impl Plan {
    /// Start building a plan for `stream`.
    pub fn builder(stream: impl Into<String>) -> PlanBuilder {
        PlanBuilder::new(stream)
    }

    /// Create a minimal plan with only a source and sink.
    pub fn new(stream: impl Into<String>, view: impl Into<String>) -> Self {
        Self {
            source: Source::new(stream),
            transforms: Vec::new(),
            filter: None,
            window: None,
            aggregate: None,
            sink: Sink::new(view),
            allowed_lateness_ms: 0,
        }
    }

    /// Validate the plan shape.
    pub fn validate(&self) -> Result<()> {
        if self.source.stream.is_empty() {
            return Err(PlanError::InvalidPlan(
                "source stream must not be empty".to_owned(),
            ));
        }
        if self.sink.view.is_empty() {
            return Err(PlanError::InvalidPlan(
                "sink view must not be empty".to_owned(),
            ));
        }
        if self.allowed_lateness_ms < 0 {
            return Err(PlanError::InvalidPlan(
                "allowed lateness must be non-negative".to_owned(),
            ));
        }

        let mut transform_names = BTreeSet::new();
        for transform in &self.transforms {
            if transform.name.is_empty() {
                return Err(PlanError::InvalidPlan(
                    "transform output name must not be empty".to_owned(),
                ));
            }
            if !transform_names.insert(transform.name.clone()) {
                return Err(PlanError::InvalidPlan(format!(
                    "duplicate transform output name: {}",
                    transform.name
                )));
            }
            transform.expr.validate()?;
        }
        if let Some(filter) = &self.filter {
            filter.validate()?;
        }

        match (&self.window, &self.aggregate) {
            (None, Some(_)) => {
                return Err(PlanError::InvalidPlan(
                    "aggregate requires a window".to_owned(),
                ));
            }
            (Some(_), None) => {
                return Err(PlanError::InvalidPlan(
                    "window requires an aggregate".to_owned(),
                ));
            }
            (Some(window), Some(aggregate)) => {
                if window.size_ms() <= 0 {
                    return Err(PlanError::InvalidPlan(
                        "window size must be greater than zero".to_owned(),
                    ));
                }
                self.validate_aggregate(aggregate)?;
            }
            (None, None) => {}
        }
        Ok(())
    }

    fn validate_aggregate(&self, aggregate: &Aggregate) -> Result<()> {
        let mut output_names = BTreeSet::new();
        for key in &aggregate.group_keys {
            if key.output.is_empty() {
                return Err(PlanError::InvalidPlan(
                    "group key output name must not be empty".to_owned(),
                ));
            }
            if !output_names.insert(key.output.clone()) {
                return Err(PlanError::InvalidPlan(format!(
                    "duplicate output name: {}",
                    key.output
                )));
            }
            key.expr.validate()?;
        }
        for spec in &aggregate.aggregates {
            if spec.output.is_empty() {
                return Err(PlanError::InvalidPlan(
                    "aggregate output name must not be empty".to_owned(),
                ));
            }
            if !output_names.insert(spec.output.clone()) {
                return Err(PlanError::InvalidPlan(format!(
                    "duplicate output name: {}",
                    spec.output
                )));
            }
            match (&spec.function, &spec.input) {
                (AggregateFunc::Count, Some(input)) => input.validate()?,
                (AggregateFunc::Count, None) => {}
                (_, None) => {
                    return Err(PlanError::InvalidPlan(format!(
                        "{} requires an input expression",
                        spec.function.name()
                    )));
                }
                (_, Some(input)) => input.validate()?,
            }
        }
        Ok(())
    }

    /// Validate and compile into an executable plan.
    pub fn compile(self) -> Result<CompiledPlan> {
        compile_plan(self)
    }
}

/// A validated plan. The execution engine accepts only this type.
#[derive(Clone, Debug, PartialEq)]
pub struct CompiledPlan {
    plan: Plan,
}

impl CompiledPlan {
    /// Borrow the validated plan.
    pub const fn plan(&self) -> &Plan {
        &self.plan
    }

    /// Source stream name.
    pub fn source_stream(&self) -> &str {
        &self.plan.source.stream
    }

    /// Result view name.
    pub fn view(&self) -> &str {
        &self.plan.sink.view
    }

    /// Transform expressions.
    pub fn transforms(&self) -> &[NamedExpr] {
        &self.plan.transforms
    }

    /// Filter expression, if present.
    pub const fn filter(&self) -> Option<&Expr> {
        self.plan.filter.as_ref()
    }

    /// Window specification, if present.
    pub const fn window(&self) -> Option<WindowSpec> {
        self.plan.window
    }

    /// Aggregate stage, if present.
    pub const fn aggregate(&self) -> Option<&Aggregate> {
        self.plan.aggregate.as_ref()
    }

    /// Allowed lateness in milliseconds.
    pub const fn allowed_lateness_ms(&self) -> i64 {
        self.plan.allowed_lateness_ms
    }

    /// True when this plan aggregates into windows.
    pub const fn is_aggregate(&self) -> bool {
        self.plan.aggregate.is_some()
    }

    /// Consume the compiled plan and return the underlying plan.
    pub fn into_plan(self) -> Plan {
        self.plan
    }
}

/// Validate and compile a plan.
pub fn compile_plan(plan: Plan) -> Result<CompiledPlan> {
    plan.validate()?;
    Ok(CompiledPlan { plan })
}

/// Builder for [`Plan`].
///
/// # Example
///
/// ```
/// use aggbalancer_plan::{
///     AggregateSpec, Expr, GroupKey, Plan, Value, WindowSpec,
/// };
///
/// let plan = Plan::builder("requests")
///     .filter(Expr::gt(Expr::column("latency_ms"), Expr::lit(Value::Float(100.0))))
///     .window(WindowSpec::tumbling(60_000))
///     .aggregate(
///         vec![GroupKey::new("route", Expr::column("route"))],
///         vec![
///             AggregateSpec::count_all("n"),
///             AggregateSpec::avg("mean", Expr::column("latency_ms")),
///         ],
///     )
///     .sink("slow_routes")
///     .build()
///     .expect("valid plan");
/// assert!(plan.compile().is_ok());
/// ```
#[derive(Clone, Debug, PartialEq)]
pub struct PlanBuilder {
    plan: Plan,
}

impl PlanBuilder {
    /// Start a plan for `stream`.
    pub fn new(stream: impl Into<String>) -> Self {
        Self {
            plan: Plan {
                source: Source::new(stream),
                transforms: Vec::new(),
                filter: None,
                window: None,
                aggregate: None,
                sink: Sink::new(String::new()),
                allowed_lateness_ms: 0,
            },
        }
    }

    /// Replace the transform list.
    pub fn transform(mut self, transforms: Vec<NamedExpr>) -> Self {
        self.plan.transforms = transforms;
        self
    }

    /// Append one transform.
    pub fn add_transform(mut self, name: impl Into<String>, expr: Expr) -> Self {
        self.plan.transforms.push(NamedExpr::new(name, expr));
        self
    }

    /// Set the filter.
    pub fn filter(mut self, predicate: Expr) -> Self {
        self.plan.filter = Some(predicate);
        self
    }

    /// Set the window.
    pub fn window(mut self, window: WindowSpec) -> Self {
        self.plan.window = Some(window);
        self
    }

    /// Set a tumbling window of `size_ms` milliseconds.
    pub fn tumbling(mut self, size_ms: i64) -> Self {
        self.plan.window = Some(WindowSpec::tumbling(size_ms));
        self
    }

    /// Set the aggregate stage.
    pub fn aggregate(mut self, group_keys: Vec<GroupKey>, aggregates: Vec<AggregateSpec>) -> Self {
        self.plan.aggregate = Some(Aggregate::new(group_keys, aggregates));
        self
    }

    /// Set allowed event-time lateness in milliseconds.
    pub fn allowed_lateness_ms(mut self, millis: i64) -> Self {
        self.plan.allowed_lateness_ms = millis;
        self
    }

    /// Alias for [`PlanBuilder::allowed_lateness_ms`].
    pub fn allowed_lateness(self, millis: i64) -> Self {
        self.allowed_lateness_ms(millis)
    }

    /// Set the result view.
    pub fn sink(mut self, view: impl Into<String>) -> Self {
        self.plan.sink = Sink::new(view);
        self
    }

    /// Borrow the plan being built.
    pub const fn plan(&self) -> &Plan {
        &self.plan
    }

    /// Validate and return the plan.
    pub fn build(self) -> Result<Plan> {
        self.plan.validate()?;
        Ok(self.plan)
    }

    /// Validate and compile the plan.
    pub fn compile(self) -> Result<CompiledPlan> {
        self.plan.compile()
    }
}

impl Plan {
    /// Convenience: evaluate a transform expression list against a row.
    ///
    /// Transform expressions see the source row and the outputs of earlier
    /// transforms in the same list.
    pub fn apply_transforms(transforms: &[NamedExpr], row: &mut Row) -> Result<()> {
        for transform in transforms {
            let value = transform.expr.eval(row)?;
            row.insert(transform.name.clone(), value);
        }
        Ok(())
    }
}
