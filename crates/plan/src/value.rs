//! Dynamic values and their total ordering.
//!
//! # Ordering and equality
//!
//! [`Value`] implements a *total* order. The rules are:
//!
//! 1. Values of different categories are ordered by category:
//!    `Null < Bool < number < Timestamp < Str`.
//! 2. `Bool` orders `false < true`; `Timestamp` orders by milliseconds; `Str`
//!    orders lexicographically by bytes.
//! 3. `Int` and `Float` are compared numerically, so `Int(1)` and `Float(1.0)`
//!    have the same numeric magnitude. If the magnitudes tie, `Int` sorts before
//!    `Float`; this keeps the order total while still allowing numeric
//!    comparisons in expressions.
//! 4. Floating point uses IEEE semantics with two deliberate canonicalizations:
//!    all NaNs compare equal (and sort after every other number), and `-0.0`
//!    compares equal to `+0.0`. There is therefore no `NaN != NaN` surprise and
//!    no ordering hole.
//!
//! Equality is *structural* except for the float rules above: `Int(1)` is not
//! equal to `Float(1.0)` even though they compare numerically in expressions.
//! Accumulators and expression comparisons explicitly promote numbers where SQL
//! semantics require it.

use std::cmp::Ordering;
use std::fmt;
use std::hash::{Hash, Hasher};

/// A dynamically typed value carried by events, expressions and accumulators.
#[derive(Clone, Debug)]
pub enum Value {
    /// SQL `NULL`. Null handling is documented per operation.
    Null,
    /// 64-bit signed integer.
    Int(i64),
    /// 64-bit IEEE-754 float. NaN is handled canonically by `Eq`/`Ord`.
    Float(f64),
    /// UTF-8 string.
    Str(String),
    /// Boolean.
    Bool(bool),
    /// Milliseconds since the Unix epoch.
    Timestamp(i64),
}

impl Value {
    /// Convenience constructor for [`Value::Null`].
    pub const fn null() -> Self {
        Self::Null
    }

    /// Convenience constructor for [`Value::Int`].
    pub const fn int(value: i64) -> Self {
        Self::Int(value)
    }

    /// Convenience constructor for [`Value::Float`].
    pub const fn float(value: f64) -> Self {
        Self::Float(value)
    }

    /// Convenience constructor for [`Value::Str`].
    pub fn string(value: impl Into<String>) -> Self {
        Self::Str(value.into())
    }

    /// Convenience constructor for [`Value::Bool`].
    pub const fn boolean(value: bool) -> Self {
        Self::Bool(value)
    }

    /// Convenience constructor for [`Value::Timestamp`].
    pub const fn timestamp(millis: i64) -> Self {
        Self::Timestamp(millis)
    }

    /// A stable name used in error messages.
    pub const fn type_name(&self) -> &'static str {
        match self {
            Self::Null => "null",
            Self::Int(_) => "int",
            Self::Float(_) => "float",
            Self::Str(_) => "string",
            Self::Bool(_) => "bool",
            Self::Timestamp(_) => "timestamp",
        }
    }

    /// True for [`Value::Null`].
    pub const fn is_null(&self) -> bool {
        matches!(self, Self::Null)
    }

    /// True for `Int` or `Float`.
    pub const fn is_number(&self) -> bool {
        matches!(self, Self::Int(_) | Self::Float(_))
    }

    /// Borrow the integer payload, if this is an `Int`.
    pub const fn as_i64(&self) -> Option<i64> {
        match self {
            Self::Int(value) => Some(*value),
            _ => None,
        }
    }

    /// Numeric value as `f64` for `Int` or `Float`.
    pub fn as_f64(&self) -> Option<f64> {
        match self {
            Self::Int(value) => Some(*value as f64),
            Self::Float(value) => Some(*value),
            _ => None,
        }
    }

    /// Borrow the string payload.
    pub fn as_str(&self) -> Option<&str> {
        match self {
            Self::Str(value) => Some(value),
            _ => None,
        }
    }

    /// Boolean payload.
    pub const fn as_bool(&self) -> Option<bool> {
        match self {
            Self::Bool(value) => Some(*value),
            _ => None,
        }
    }

    /// Timestamp payload in milliseconds.
    pub const fn as_timestamp(&self) -> Option<i64> {
        match self {
            Self::Timestamp(value) => Some(*value),
            _ => None,
        }
    }

    /// Internal helper: canonical float ordering (NaNs equal and greatest,
    /// `-0.0 == +0.0`).
    pub(crate) fn cmp_float(left: f64, right: f64) -> Ordering {
        match (left.is_nan(), right.is_nan()) {
            (true, true) => Ordering::Equal,
            (true, false) => Ordering::Greater,
            (false, true) => Ordering::Less,
            (false, false) => left.partial_cmp(&right).unwrap_or(Ordering::Equal),
        }
    }

    fn category(&self) -> u8 {
        match self {
            Self::Null => 0,
            Self::Bool(_) => 1,
            Self::Int(_) | Self::Float(_) => 2,
            Self::Timestamp(_) => 3,
            Self::Str(_) => 4,
        }
    }

    fn cmp_same_category(&self, other: &Self) -> Ordering {
        match (self, other) {
            (Self::Null, Self::Null) => Ordering::Equal,
            (Self::Bool(a), Self::Bool(b)) => a.cmp(b),
            (Self::Int(a), Self::Int(b)) => a.cmp(b),
            (Self::Float(a), Self::Float(b)) => Self::cmp_float(*a, *b),
            (Self::Int(a), Self::Float(b)) => {
                if b.is_nan() {
                    Ordering::Less
                } else {
                    (*a as f64)
                        .partial_cmp(b)
                        .unwrap_or(Ordering::Less)
                        .then(Ordering::Less)
                }
            }
            (Self::Float(a), Self::Int(b)) => {
                if a.is_nan() {
                    Ordering::Greater
                } else {
                    a.partial_cmp(&(*b as f64))
                        .unwrap_or(Ordering::Greater)
                        .then(Ordering::Greater)
                }
            }
            (Self::Timestamp(a), Self::Timestamp(b)) => a.cmp(b),
            (Self::Str(a), Self::Str(b)) => a.cmp(b),
            // The caller only invokes this for equal categories.
            _ => self.category().cmp(&other.category()),
        }
    }
}

impl PartialEq for Value {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Null, Self::Null) => true,
            (Self::Bool(a), Self::Bool(b)) => a == b,
            (Self::Int(a), Self::Int(b)) => a == b,
            (Self::Float(a), Self::Float(b)) => Self::cmp_float(*a, *b) == Ordering::Equal,
            (Self::Str(a), Self::Str(b)) => a == b,
            (Self::Timestamp(a), Self::Timestamp(b)) => a == b,
            _ => false,
        }
    }
}

impl Eq for Value {}

impl Hash for Value {
    fn hash<H: Hasher>(&self, state: &mut H) {
        match self {
            Self::Null => 0u8.hash(state),
            Self::Int(value) => {
                1u8.hash(state);
                value.hash(state);
            }
            Self::Float(value) => {
                2u8.hash(state);
                // Hash the same canonical representation used by Eq/Ord.
                let bits = if value.is_nan() {
                    f64::NAN.to_bits()
                } else if *value == 0.0 {
                    0.0f64.to_bits()
                } else {
                    value.to_bits()
                };
                bits.hash(state);
            }
            Self::Str(value) => {
                3u8.hash(state);
                value.hash(state);
            }
            Self::Bool(value) => {
                4u8.hash(state);
                value.hash(state);
            }
            Self::Timestamp(value) => {
                5u8.hash(state);
                value.hash(state);
            }
        }
    }
}

impl PartialOrd for Value {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Value {
    fn cmp(&self, other: &Self) -> Ordering {
        let left = self.category();
        let right = other.category();
        if left == right {
            self.cmp_same_category(other)
        } else {
            left.cmp(&right)
        }
    }
}

impl fmt::Display for Value {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Null => f.write_str("NULL"),
            Self::Int(value) => write!(f, "{value}"),
            Self::Float(value) => write!(f, "{value}"),
            Self::Str(value) => write!(f, "{value}"),
            Self::Bool(value) => write!(f, "{value}"),
            Self::Timestamp(value) => write!(f, "{value}ms"),
        }
    }
}

impl From<i64> for Value {
    fn from(value: i64) -> Self {
        Self::Int(value)
    }
}

impl From<i32> for Value {
    fn from(value: i32) -> Self {
        Self::Int(value as i64)
    }
}

impl From<f64> for Value {
    fn from(value: f64) -> Self {
        Self::Float(value)
    }
}

impl From<bool> for Value {
    fn from(value: bool) -> Self {
        Self::Bool(value)
    }
}

impl From<String> for Value {
    fn from(value: String) -> Self {
        Self::Str(value)
    }
}

impl From<&str> for Value {
    fn from(value: &str) -> Self {
        Self::Str(value.to_owned())
    }
}

/// Compare two values as numbers, promoting `Int` to `Float` when needed.
///
/// Returns `None` when either value is not numeric. NaN is ordered after every
/// finite value, matching [`Value`]'s total order.
pub(crate) fn numeric_cmp(left: &Value, right: &Value) -> Option<Ordering> {
    match (left, right) {
        (Value::Int(a), Value::Int(b)) => Some(a.cmp(b)),
        (Value::Float(a), Value::Float(b)) => Some(Value::cmp_float(*a, *b)),
        (Value::Int(a), Value::Float(b)) => {
            if b.is_nan() {
                Some(Ordering::Less)
            } else {
                Some((*a as f64).partial_cmp(b).unwrap_or(Ordering::Less))
            }
        }
        (Value::Float(a), Value::Int(b)) => {
            if a.is_nan() {
                Some(Ordering::Greater)
            } else {
                Some(a.partial_cmp(&(*b as f64)).unwrap_or(Ordering::Greater))
            }
        }
        _ => None,
    }
}
