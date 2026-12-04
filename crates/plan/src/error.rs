//! Typed errors for plans, expressions, accumulators and execution.
//!
//! Nothing in this crate panics on user input: malformed plans, expressions,
//! events and serialized state are all reported through [`PlanError`].

use std::fmt;

/// Result alias used throughout the plan crate.
pub type Result<T, E = PlanError> = std::result::Result<T, E>;

/// Errors produced by plan validation, expression evaluation and execution.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PlanError {
    /// A column referenced by an expression was not present in the row.
    UnknownColumn(String),

    /// An expression or accumulator received a value of the wrong type.
    TypeMismatch {
        /// Human-readable expected type.
        expected: String,
        /// Human-readable actual type.
        actual: String,
    },

    /// Integer division by zero (or floating-point division by `0.0`).
    DivisionByZero,

    /// Checked integer arithmetic overflowed.
    ArithmeticOverflow,

    /// A non-finite float was fed to `sum` or `avg`.
    NonFinite,

    /// A plan shape is illegal.
    InvalidPlan(String),

    /// Serialized accumulator or engine state is malformed.
    InvalidState(String),

    /// Two accumulators of different kinds were merged.
    InvalidMerge(String),

    /// An event could not be processed.
    InvalidEvent(String),
}

impl fmt::Display for PlanError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnknownColumn(name) => write!(formatter, "unknown column: {name}"),
            Self::TypeMismatch { expected, actual } => {
                write!(
                    formatter,
                    "type mismatch: expected {expected}, got {actual}"
                )
            }
            Self::DivisionByZero => formatter.write_str("division by zero"),
            Self::ArithmeticOverflow => formatter.write_str("arithmetic overflow"),
            Self::NonFinite => formatter.write_str("non-finite value cannot be aggregated"),
            Self::InvalidPlan(message) => write!(formatter, "invalid plan: {message}"),
            Self::InvalidState(message) => write!(formatter, "invalid state: {message}"),
            Self::InvalidMerge(message) => {
                write!(formatter, "invalid accumulator merge: {message}")
            }
            Self::InvalidEvent(message) => write!(formatter, "invalid event: {message}"),
        }
    }
}

impl std::error::Error for PlanError {}
