//! Event-time tumbling-window execution.
//!
//! # Model
//!
//! Each event carries an explicit event time in milliseconds and a row of
//! fields. Events flow through transform and filter expressions, then into the
//! window/aggregate stages.
//!
//! The watermark is `max(event time seen) - allowed_lateness_ms`. A tumbling
//! window `[start, start + size)` closes as soon as the watermark is greater
//! than or equal to `start + size`. Open state is keyed by
//! `(window_start, group_key)` in a `BTreeMap`, so closure output is sorted
//! deterministically and closed windows can be removed immediately.
//!
//! An event is late when its timestamp is strictly below the current watermark
//! (after observing the event). Late events are counted in
//! [`Engine::late_dropped`] and dropped. This is exactly the allowed-lateness
//! rule from the architecture: the watermark is derived from event time alone,
//! so replay is deterministic.
//!
//! [`Engine::snapshot_state`] serializes the open windows, the maximum event
//! time and the late-drop counter. The format is canonical: the same events in
//! any batch split produce byte-identical state. [`Engine::restore_state`]
//! accepts only that canonical format and reports malformed input as a typed
//! error without panicking.

use std::collections::BTreeMap;

use crate::accumulator::{Accumulator, AccumulatorKind};
use crate::codec::{Cursor, read_value, write_bytes, write_i64, write_u8, write_u64, write_value};
use crate::error::{PlanError, Result};
use crate::expr::{Expr, Row};
use crate::plan::{Aggregate, AggregateFunc, AggregateSpec, CompiledPlan, Plan, WindowSpec};
use crate::value::Value;

const SNAPSHOT_MAGIC: &[u8] = b"AGPLN001";

/// One input event.
#[derive(Clone, Debug, PartialEq)]
pub struct Event {
    /// Event time in milliseconds since the Unix epoch.
    pub time_ms: i64,
    /// Input columns.
    pub fields: Row,
}

impl Event {
    /// Create an event.
    pub fn new(time_ms: i64, fields: Row) -> Self {
        Self { time_ms, fields }
    }

    /// Add one column.
    pub fn with_field(mut self, name: impl Into<String>, value: Value) -> Self {
        self.fields.insert(name.into(), value);
        self
    }
}

/// One result row, either a closed-window aggregate row or (for non-aggregate
/// plans) a pass-through row.
#[derive(Clone, Debug, PartialEq)]
pub struct OutputRow {
    /// Result view name from the plan's sink.
    pub view: String,
    /// Window start in milliseconds. `None` for pass-through plans.
    pub window_start: Option<i64>,
    /// Window end in milliseconds. `None` for pass-through plans.
    pub window_end: Option<i64>,
    /// Group key values, in the aggregate's declared order.
    pub group: Vec<Value>,
    /// Output columns, including group keys.
    pub values: Row,
}

impl OutputRow {
    /// Look up an output column.
    pub fn get(&self, name: &str) -> Option<&Value> {
        self.values.get(name)
    }
}

/// Key of open aggregation state.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct WindowKey {
    window_start: i64,
    group: Vec<Value>,
}

/// Aggregation state for one open window and group.
#[derive(Clone, Debug, PartialEq)]
struct WindowState {
    accumulators: Vec<Accumulator>,
}

impl WindowState {
    fn new(aggregate: &Aggregate) -> Self {
        Self {
            accumulators: aggregate
                .aggregates
                .iter()
                .map(|spec| accumulator_for(spec.function))
                .collect(),
        }
    }
}

/// Event-time execution engine.
///
/// Construct it from a validated [`CompiledPlan`]. Invalid plans cannot be
/// passed to the engine.
pub struct Engine {
    plan: CompiledPlan,
    max_event_time: Option<i64>,
    watermark: Option<i64>,
    late_dropped: u64,
    state: BTreeMap<WindowKey, WindowState>,
}

impl Engine {
    /// Create an engine for a compiled plan.
    pub fn new(plan: CompiledPlan) -> Self {
        Self {
            plan,
            max_event_time: None,
            watermark: None,
            late_dropped: 0,
            state: BTreeMap::new(),
        }
    }

    /// Compile and create an engine in one step.
    pub fn from_plan(plan: Plan) -> Result<Self> {
        Ok(Self::new(plan.compile()?))
    }

    /// The compiled plan.
    pub const fn plan(&self) -> &CompiledPlan {
        &self.plan
    }

    /// Push one event and return any windows that closed because of it.
    ///
    /// The return value is sorted by `(window_start, group key)`.
    pub fn push(&mut self, event: Event) -> Result<Vec<OutputRow>> {
        self.observe(event.time_ms);

        if !self.plan.is_aggregate() {
            let Some(row) = self.prepare_row(&event.fields)? else {
                return Ok(Vec::new());
            };
            return Ok(vec![OutputRow {
                view: self.plan.view().to_owned(),
                window_start: None,
                window_end: None,
                group: Vec::new(),
                values: row,
            }]);
        }

        if let Some(watermark) = self.watermark
            && event.time_ms < watermark
        {
            self.late_dropped = self.late_dropped.saturating_add(1);
            return self.close_ready();
        }

        let Some(row) = self.prepare_row(&event.fields)? else {
            return self.close_ready();
        };
        let aggregate = self.plan.aggregate().ok_or_else(|| {
            PlanError::InvalidPlan("aggregate plan lost its aggregate".to_owned())
        })?;
        let window = self
            .plan
            .window()
            .ok_or_else(|| PlanError::InvalidPlan("aggregate plan lost its window".to_owned()))?;

        let mut group = Vec::with_capacity(aggregate.group_keys.len());
        for key in &aggregate.group_keys {
            group.push(key.expr.eval(&row)?);
        }

        let mut inputs = Vec::with_capacity(aggregate.aggregates.len());
        for spec in &aggregate.aggregates {
            let value = match &spec.input {
                Some(expr) => Some(expr.eval(&row)?),
                None => None,
            };
            let value = match (spec.function, value) {
                (AggregateFunc::Count, None) => Value::Int(1),
                (_, Some(value)) => value,
                (_, None) => {
                    return Err(PlanError::InvalidPlan(format!(
                        "{} requires an input expression",
                        spec.function.name()
                    )));
                }
            };
            validate_aggregate_input(spec.function, &value)?;
            inputs.push(value);
        }

        let window_start = tumbling_start(event.time_ms, window.size_ms())?;
        let key = WindowKey {
            window_start,
            group,
        };
        let state = self
            .state
            .entry(key)
            .or_insert_with(|| WindowState::new(aggregate));
        if state.accumulators.len() != aggregate.aggregates.len() {
            return Err(PlanError::InvalidState(
                "open window has the wrong number of accumulators".to_owned(),
            ));
        }
        for (index, value) in inputs.into_iter().enumerate() {
            state.accumulators[index].add(value)?;
        }

        self.close_ready()
    }

    /// Push a batch of events. Batching does not affect the result: windows are
    /// closed as soon as their end is reached while the events are applied in
    /// order.
    pub fn push_batch<I, E>(&mut self, events: I) -> Result<Vec<OutputRow>>
    where
        I: IntoIterator<Item = E>,
        E: std::borrow::Borrow<Event>,
    {
        let mut output = Vec::new();
        for event in events {
            output.extend(self.push(event.borrow().clone())?);
        }
        Ok(output)
    }

    /// Close every still-open window, in deterministic order.
    ///
    /// This is intended for end-of-stream/tests. Normal streaming execution
    /// relies on the watermark to close windows.
    pub fn flush(&mut self) -> Result<Vec<OutputRow>> {
        let Some(window) = self.plan.window() else {
            return Ok(Vec::new());
        };
        let Some(_) = self.plan.aggregate() else {
            return Ok(Vec::new());
        };
        let size = window.size_ms();
        let mut output = Vec::new();
        while let Some((key, state)) = self.state.pop_first() {
            output.push(self.materialize(key, state, size)?);
        }
        Ok(output)
    }

    /// Alias for [`Engine::flush`].
    pub fn finish(&mut self) -> Result<Vec<OutputRow>> {
        self.flush()
    }

    /// Highest event time observed so far.
    pub const fn max_event_time(&self) -> Option<i64> {
        self.max_event_time
    }

    /// Current watermark, or `None` before the first event.
    pub const fn watermark(&self) -> Option<i64> {
        self.watermark
    }

    /// Number of events dropped because they were later than allowed.
    pub const fn late_dropped(&self) -> u64 {
        self.late_dropped
    }

    /// Number of currently open `(window, group)` states.
    pub fn open_window_count(&self) -> usize {
        self.state.len()
    }

    /// Materializes the currently open windows without closing or mutating them.
    ///
    /// Rows are returned in `(window_start, group key)` order, matching the
    /// closed-window output order. Pass-through plans have no window state, so
    /// this returns an empty vector for them.
    pub fn open_rows(&self) -> Result<Vec<OutputRow>> {
        let (Some(window), Some(_)) = (self.plan.window(), self.plan.aggregate()) else {
            return Ok(Vec::new());
        };
        let size = window.size_ms();
        let mut rows = Vec::with_capacity(self.state.len());
        for (key, state) in &self.state {
            rows.push(self.materialize(key.clone(), state.clone(), size)?);
        }
        Ok(rows)
    }

    /// Serialize open state deterministically.
    ///
    /// The bytes include the maximum event time and the late-drop count, so a
    /// restored engine continues exactly where the snapshot was taken.
    pub fn snapshot_state(&self) -> Vec<u8> {
        let mut out = Vec::new();
        write_bytes(&mut out, SNAPSHOT_MAGIC);
        match self.max_event_time {
            Some(value) => {
                write_u8(&mut out, 1);
                write_i64(&mut out, value);
            }
            None => write_u8(&mut out, 0),
        }
        write_u64(&mut out, self.late_dropped);
        write_u64(&mut out, self.state.len() as u64);
        for (key, state) in &self.state {
            write_i64(&mut out, key.window_start);
            write_u64(&mut out, key.group.len() as u64);
            for value in &key.group {
                write_value(&mut out, value);
            }
            write_u64(&mut out, state.accumulators.len() as u64);
            for accumulator in &state.accumulators {
                write_bytes(&mut out, &accumulator.serialize());
            }
        }
        out
    }

    /// Restore state written by [`Engine::snapshot_state`].
    ///
    /// The engine is not modified if parsing or validation fails.
    pub fn restore_state(&mut self, bytes: &[u8]) -> Result<()> {
        let mut cursor = Cursor::new(bytes);
        let magic = cursor.read_bytes("snapshot magic")?;
        if magic != SNAPSHOT_MAGIC {
            return Err(PlanError::InvalidState(
                "unrecognized engine snapshot".to_owned(),
            ));
        }
        let max_event_time = match cursor.read_u8()? {
            0 => None,
            1 => Some(cursor.read_i64()?),
            tag => {
                return Err(PlanError::InvalidState(format!(
                    "invalid max-event-time tag {tag}"
                )));
            }
        };
        let late_dropped = cursor.read_u64()?;
        let window_count = read_count(&mut cursor, "window count")?;
        if window_count > cursor.remaining() / 8 + 1 {
            return Err(PlanError::InvalidState(
                "window count exceeds snapshot size".to_owned(),
            ));
        }

        let aggregate = self.plan.aggregate();
        if aggregate.is_none() && window_count != 0 {
            return Err(PlanError::InvalidState(
                "pass-through plan cannot restore window state".to_owned(),
            ));
        }

        let mut state = BTreeMap::new();
        for _ in 0..window_count {
            let window_start = cursor.read_i64()?;
            if let Some(window) = self.plan.window() {
                let size = window.size_ms();
                if size > 0 && window_start.rem_euclid(size) != 0 {
                    return Err(PlanError::InvalidState(format!(
                        "window start {window_start} is not aligned to size {size}"
                    )));
                }
            }
            let group_len = read_count(&mut cursor, "group length")?;
            if group_len > cursor.remaining() {
                return Err(PlanError::InvalidState(
                    "group length exceeds snapshot size".to_owned(),
                ));
            }
            let mut group = Vec::with_capacity(group_len);
            for _ in 0..group_len {
                group.push(read_value(&mut cursor)?);
            }
            let accumulator_count = read_count(&mut cursor, "accumulator count")?;
            if accumulator_count > cursor.remaining() / 9 + 1 {
                return Err(PlanError::InvalidState(
                    "accumulator count exceeds snapshot size".to_owned(),
                ));
            }
            let mut accumulators = Vec::with_capacity(accumulator_count);
            for _ in 0..accumulator_count {
                let bytes = cursor.read_bytes("accumulator")?;
                accumulators.push(Accumulator::deserialize(bytes)?);
            }

            if let Some(aggregate) = aggregate {
                validate_restored_row(aggregate, &group, &accumulators)?;
            }
            let key = WindowKey {
                window_start,
                group,
            };
            if state.insert(key, WindowState { accumulators }).is_some() {
                return Err(PlanError::InvalidState(
                    "duplicate window key in snapshot".to_owned(),
                ));
            }
        }
        if !cursor.is_empty() {
            return Err(PlanError::InvalidState(format!(
                "{} trailing bytes after engine snapshot",
                cursor.remaining()
            )));
        }

        self.state = state;
        self.max_event_time = max_event_time;
        self.watermark =
            max_event_time.map(|value| value.saturating_sub(self.plan.allowed_lateness_ms()));
        self.late_dropped = late_dropped;
        Ok(())
    }

    fn observe(&mut self, time_ms: i64) {
        let maximum = match self.max_event_time {
            Some(current) => current.max(time_ms),
            None => time_ms,
        };
        self.max_event_time = Some(maximum);
        self.watermark = Some(maximum.saturating_sub(self.plan.allowed_lateness_ms()));
    }

    fn prepare_row(&self, fields: &Row) -> Result<Option<Row>> {
        let mut row = fields.clone();
        Plan::apply_transforms(self.plan.transforms(), &mut row)?;
        if let Some(filter) = self.plan.filter() {
            match filter.eval(&row)? {
                Value::Bool(true) => {}
                Value::Bool(false) | Value::Null => return Ok(None),
                other => {
                    return Err(PlanError::TypeMismatch {
                        expected: "bool".to_owned(),
                        actual: other.type_name().to_owned(),
                    });
                }
            }
        }
        Ok(Some(row))
    }

    fn close_ready(&mut self) -> Result<Vec<OutputRow>> {
        let (Some(watermark), Some(window), Some(_)) =
            (self.watermark, self.plan.window(), self.plan.aggregate())
        else {
            return Ok(Vec::new());
        };
        let size = window.size_ms();
        let mut output = Vec::new();
        while let Some((key, _)) = self.state.first_key_value() {
            let end = key.window_start.saturating_add(size);
            if end > watermark {
                break;
            }
            let Some((key, state)) = self.state.pop_first() else {
                break;
            };
            output.push(self.materialize(key, state, size)?);
        }
        Ok(output)
    }

    fn materialize(&self, key: WindowKey, state: WindowState, size: i64) -> Result<OutputRow> {
        let aggregate = self.plan.aggregate().ok_or_else(|| {
            PlanError::InvalidPlan("aggregate row without aggregate stage".to_owned())
        })?;
        if key.group.len() != aggregate.group_keys.len() {
            return Err(PlanError::InvalidState(
                "window key has the wrong number of group values".to_owned(),
            ));
        }
        if state.accumulators.len() != aggregate.aggregates.len() {
            return Err(PlanError::InvalidState(
                "window state has the wrong number of accumulators".to_owned(),
            ));
        }
        let mut values = Row::new();
        for (index, group_key) in aggregate.group_keys.iter().enumerate() {
            values.insert(group_key.output.clone(), key.group[index].clone());
        }
        for (index, spec) in aggregate.aggregates.iter().enumerate() {
            values.insert(spec.output.clone(), state.accumulators[index].value());
        }
        Ok(OutputRow {
            view: self.plan.view().to_owned(),
            window_start: Some(key.window_start),
            window_end: Some(key.window_start.saturating_add(size)),
            group: key.group,
            values,
        })
    }
}

fn accumulator_for(function: AggregateFunc) -> Accumulator {
    match function {
        AggregateFunc::Count => Accumulator::count(),
        AggregateFunc::Sum => Accumulator::sum(),
        AggregateFunc::Min => Accumulator::min(),
        AggregateFunc::Max => Accumulator::max(),
        AggregateFunc::Avg => Accumulator::avg(),
    }
}

fn accumulator_kind(function: AggregateFunc) -> AccumulatorKind {
    match function {
        AggregateFunc::Count => AccumulatorKind::Count,
        AggregateFunc::Sum => AccumulatorKind::Sum,
        AggregateFunc::Min => AccumulatorKind::Min,
        AggregateFunc::Max => AccumulatorKind::Max,
        AggregateFunc::Avg => AccumulatorKind::Avg,
    }
}

/// Validate an input before touching state, so one bad event cannot partially
/// update a group.
fn validate_aggregate_input(function: AggregateFunc, value: &Value) -> Result<()> {
    match function {
        AggregateFunc::Count | AggregateFunc::Min | AggregateFunc::Max => Ok(()),
        AggregateFunc::Sum | AggregateFunc::Avg => match value {
            Value::Null | Value::Int(_) => Ok(()),
            Value::Float(value) if value.is_finite() => Ok(()),
            Value::Float(_) => Err(PlanError::NonFinite),
            other => Err(PlanError::TypeMismatch {
                expected: "numeric value".to_owned(),
                actual: other.type_name().to_owned(),
            }),
        },
    }
}

fn read_count(cursor: &mut Cursor<'_>, what: &str) -> Result<usize> {
    let value = cursor.read_u64()?;
    usize::try_from(value)
        .map_err(|_| PlanError::InvalidState(format!("{what} does not fit in usize")))
}

fn tumbling_start(time_ms: i64, size_ms: i64) -> Result<i64> {
    if size_ms <= 0 {
        return Err(PlanError::InvalidPlan(
            "window size must be greater than zero".to_owned(),
        ));
    }
    time_ms
        .div_euclid(size_ms)
        .checked_mul(size_ms)
        .ok_or_else(|| PlanError::InvalidEvent("event time overflows window".to_owned()))
}

fn validate_restored_row(
    aggregate: &Aggregate,
    group: &[Value],
    accumulators: &[Accumulator],
) -> Result<()> {
    if group.len() != aggregate.group_keys.len() {
        return Err(PlanError::InvalidState(
            "snapshot group has the wrong number of values".to_owned(),
        ));
    }
    if accumulators.len() != aggregate.aggregates.len() {
        return Err(PlanError::InvalidState(
            "snapshot row has the wrong number of accumulators".to_owned(),
        ));
    }
    for (accumulator, spec) in accumulators.iter().zip(&aggregate.aggregates) {
        if accumulator.kind() != accumulator_kind(spec.function) {
            return Err(PlanError::InvalidState(format!(
                "snapshot has {} where {} was expected",
                accumulator.kind().name(),
                spec.function.name()
            )));
        }
    }
    Ok(())
}

/// Validate an aggregate expression statically, including its input/output
/// names. Exposed for front-ends that build specs before a whole plan.
pub fn validate_aggregate(aggregate: &Aggregate) -> Result<()> {
    let plan = Plan {
        source: crate::plan::Source::new("validation"),
        transforms: Vec::new(),
        filter: None,
        window: Some(WindowSpec::tumbling(1)),
        aggregate: Some(aggregate.clone()),
        sink: crate::plan::Sink::new("validation"),
        allowed_lateness_ms: 0,
    };
    plan.validate()
}

/// Validate that an expression only references structurally valid columns and
/// has correct function arities.
pub fn validate_expr(expr: &Expr) -> Result<()> {
    expr.validate()
}

/// Validate an aggregate spec in isolation.
pub fn validate_aggregate_spec(spec: &AggregateSpec) -> Result<()> {
    validate_aggregate(&Aggregate::new(Vec::new(), vec![spec.clone()]))
}
