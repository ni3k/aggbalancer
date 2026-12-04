//! Aggregate accumulators.
//!
//! # Semantics
//!
//! - `count` counts non-null inputs. `count(*)` is represented by the plan as a
//!   literal input, so it goes through the same path.
//! - `sum` ignores nulls. With only integers it keeps an exact `i128` running
//!   total; the value is an `Int` while it fits in `i64`, otherwise a `Float`.
//!   As soon as a float is added the result is a `Float`. Non-finite floats are
//!   rejected with [`PlanError::NonFinite`].
//! - `avg` ignores nulls and always returns a `Float` (or `Null` when empty).
//! - `min`/`max` ignore nulls explicitly. An empty min/max (or one that has only
//!   seen nulls) is `Null`. Non-null values of different types are compared with
//!   [`Value`]'s total order.
//!
//! # Exact sums and mergeability
//!
//! A plain `f64` running sum is not associative. To make `merge` genuinely
//! associative and commutative for all finite floats, float sums are represented
//! exactly as an integer multiple of `2^-1074` (the smallest subnormal). That
//! representation is exact for every finite `f64`, so reordering or regrouping
//! additions cannot change the state. Conversion back to `f64` rounds once, at
//! `value()` time.

use num_bigint::{BigInt, BigUint, Sign};
use num_traits::{One, ToPrimitive, Zero};

use crate::codec::{
    Cursor, read_bigint, read_optional_value, write_bigint, write_bool, write_optional_value,
    write_u8, write_u64,
};
use crate::error::{PlanError, Result};
use crate::value::Value;

/// The five v0 aggregate kinds.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum AccumulatorKind {
    /// Count of non-null inputs.
    Count,
    /// Sum of numeric inputs.
    Sum,
    /// Minimum of non-null inputs.
    Min,
    /// Maximum of non-null inputs.
    Max,
    /// Arithmetic mean of numeric inputs.
    Avg,
}

impl AccumulatorKind {
    /// Stable name used in error messages.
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

/// Serialization tag for [`Accumulator`].
const TAG_COUNT: u8 = 0;
const TAG_SUM: u8 = 1;
const TAG_MIN: u8 = 2;
const TAG_MAX: u8 = 3;
const TAG_AVG: u8 = 4;

/// Number of fractional bits used by the exact float representation.
const SCALE_BITS: u32 = 1074;

/// A numeric accumulator that can be serialized and merged.
#[derive(Clone, Debug, PartialEq)]
pub enum Accumulator {
    /// Non-null input count.
    Count(CountAccumulator),
    /// Exact numeric sum.
    Sum(SumAccumulator),
    /// Minimum non-null value.
    Min(MinAccumulator),
    /// Maximum non-null value.
    Max(MaxAccumulator),
    /// Sum plus non-null count.
    Avg(AvgAccumulator),
}

impl Accumulator {
    /// Create an empty accumulator of the requested kind.
    pub fn new(kind: AccumulatorKind) -> Self {
        match kind {
            AccumulatorKind::Count => Self::count(),
            AccumulatorKind::Sum => Self::sum(),
            AccumulatorKind::Min => Self::min(),
            AccumulatorKind::Max => Self::max(),
            AccumulatorKind::Avg => Self::avg(),
        }
    }

    /// Create an empty `count` accumulator.
    pub fn count() -> Self {
        Self::Count(CountAccumulator::new())
    }

    /// Create an empty `sum` accumulator.
    pub fn sum() -> Self {
        Self::Sum(SumAccumulator::new())
    }

    /// Create an empty `min` accumulator.
    pub fn min() -> Self {
        Self::Min(MinAccumulator::new())
    }

    /// Create an empty `max` accumulator.
    pub fn max() -> Self {
        Self::Max(MaxAccumulator::new())
    }

    /// Create an empty `avg` accumulator.
    pub fn avg() -> Self {
        Self::Avg(AvgAccumulator::new())
    }

    /// The kind of this accumulator.
    pub const fn kind(&self) -> AccumulatorKind {
        match self {
            Self::Count(_) => AccumulatorKind::Count,
            Self::Sum(_) => AccumulatorKind::Sum,
            Self::Min(_) => AccumulatorKind::Min,
            Self::Max(_) => AccumulatorKind::Max,
            Self::Avg(_) => AccumulatorKind::Avg,
        }
    }

    /// Stable name of this accumulator, for diagnostics.
    pub const fn name(&self) -> &'static str {
        self.kind().name()
    }

    /// Add one input value.
    ///
    /// Nulls are ignored by every accumulator. Type errors and non-finite float
    /// errors are reported without modifying the accumulator.
    pub fn add(&mut self, value: Value) -> Result<()> {
        match self {
            Self::Count(accumulator) => accumulator.add(value),
            Self::Sum(accumulator) => accumulator.add(value),
            Self::Min(accumulator) => accumulator.add(value),
            Self::Max(accumulator) => accumulator.add(value),
            Self::Avg(accumulator) => accumulator.add(value),
        }
    }

    /// Merge `other` into `self`.
    ///
    /// `other` must be the same kind. The operation is associative and
    /// commutative; see the module documentation for the float-sum argument.
    pub fn merge(&mut self, other: &Self) -> Result<()> {
        let self_kind = self.kind();
        match (self, other) {
            (Self::Count(left), Self::Count(right)) => left.merge(right),
            (Self::Sum(left), Self::Sum(right)) => left.merge(right),
            (Self::Min(left), Self::Min(right)) => left.merge(right),
            (Self::Max(left), Self::Max(right)) => left.merge(right),
            (Self::Avg(left), Self::Avg(right)) => left.merge(right),
            _ => Err(PlanError::InvalidMerge(format!(
                "cannot merge {} into {}",
                other.kind().name(),
                self_kind.name()
            ))),
        }
    }

    /// The current aggregate value. Empty aggregates are `Null` except `count`,
    /// which is `Int(0)`.
    pub fn value(&self) -> Value {
        match self {
            Self::Count(accumulator) => accumulator.value(),
            Self::Sum(accumulator) => accumulator.value(),
            Self::Min(accumulator) => accumulator.value(),
            Self::Max(accumulator) => accumulator.value(),
            Self::Avg(accumulator) => accumulator.value(),
        }
    }

    /// Serialize to a stable byte string.
    pub fn serialize(&self) -> Vec<u8> {
        let mut out = Vec::new();
        match self {
            Self::Count(accumulator) => {
                write_u8(&mut out, TAG_COUNT);
                write_u64(&mut out, accumulator.count);
            }
            Self::Sum(accumulator) => {
                write_u8(&mut out, TAG_SUM);
                accumulator.encode_state(&mut out);
            }
            Self::Min(accumulator) => {
                write_u8(&mut out, TAG_MIN);
                write_optional_value(&mut out, &accumulator.value);
            }
            Self::Max(accumulator) => {
                write_u8(&mut out, TAG_MAX);
                write_optional_value(&mut out, &accumulator.value);
            }
            Self::Avg(accumulator) => {
                write_u8(&mut out, TAG_AVG);
                accumulator.sum.encode_state(&mut out);
                write_u64(&mut out, accumulator.count);
            }
        }
        out
    }

    /// Deserialize an accumulator produced by [`Accumulator::serialize`].
    ///
    /// Unknown tags, truncation and invalid UTF-8 are typed errors, never
    /// panics.
    pub fn deserialize(bytes: &[u8]) -> Result<Self> {
        let mut cursor = Cursor::new(bytes);
        let accumulator = match cursor.read_u8()? {
            TAG_COUNT => {
                let count = cursor.read_u64()?;
                Self::Count(CountAccumulator { count })
            }
            TAG_SUM => Self::Sum(SumAccumulator::decode_state(&mut cursor)?),
            TAG_MIN => Self::Min(MinAccumulator {
                value: read_optional_value(&mut cursor)?,
            }),
            TAG_MAX => Self::Max(MaxAccumulator {
                value: read_optional_value(&mut cursor)?,
            }),
            TAG_AVG => {
                let sum = SumAccumulator::decode_state(&mut cursor)?;
                let count = cursor.read_u64()?;
                AvgAccumulator::validate_parts(&sum, count)?;
                Self::Avg(AvgAccumulator { sum, count })
            }
            tag => {
                return Err(PlanError::InvalidState(format!(
                    "unknown accumulator tag {tag}"
                )));
            }
        };
        if !cursor.is_empty() {
            return Err(PlanError::InvalidState(format!(
                "{} trailing bytes after accumulator",
                cursor.remaining()
            )));
        }
        Ok(accumulator)
    }
}

/// State of a [`SumAccumulator`]. `Int` is exact until it no longer fits an
/// `i128`; `Exact` is an integer multiple of `2^-1074`.
#[derive(Clone, Debug, PartialEq)]
enum SumState {
    Int(i128),
    Exact(BigInt),
}

impl SumState {
    fn to_exact(&self) -> BigInt {
        match self {
            Self::Int(value) => int_to_exact(*value),
            Self::Exact(value) => value.clone(),
        }
    }

    fn is_zero(&self) -> bool {
        match self {
            Self::Int(value) => *value == 0,
            Self::Exact(value) => value.is_zero(),
        }
    }
}

/// Exact, mergeable `sum`.
#[derive(Clone, Debug, PartialEq)]
pub struct SumAccumulator {
    seen: bool,
    state: SumState,
}

impl Default for SumAccumulator {
    fn default() -> Self {
        Self::new()
    }
}

impl SumAccumulator {
    /// Create an empty sum.
    pub fn new() -> Self {
        Self {
            seen: false,
            state: SumState::Int(0),
        }
    }

    /// Whether any non-null input has been seen.
    pub const fn seen(&self) -> bool {
        self.seen
    }

    /// Add one value. Null is ignored; non-numeric and non-finite values are
    /// rejected.
    pub fn add(&mut self, value: Value) -> Result<()> {
        match value {
            Value::Null => Ok(()),
            Value::Int(value) => {
                self.seen = true;
                self.add_int(value);
                Ok(())
            }
            Value::Float(value) => {
                if !value.is_finite() {
                    return Err(PlanError::NonFinite);
                }
                self.seen = true;
                self.add_exact(float_to_exact(value)?);
                Ok(())
            }
            other => Err(PlanError::TypeMismatch {
                expected: "numeric value".to_owned(),
                actual: other.type_name().to_owned(),
            }),
        }
    }

    /// Merge another sum of the same kind.
    pub fn merge(&mut self, other: &Self) -> Result<()> {
        self.seen |= other.seen;
        self.state = match (&self.state, &other.state) {
            (SumState::Int(left), SumState::Int(right)) => match left.checked_add(*right) {
                Some(sum) => SumState::Int(sum),
                None => SumState::Exact(int_to_exact(*left) + int_to_exact(*right)),
            },
            (left, right) => SumState::Exact(left.to_exact() + right.to_exact()),
        };
        Ok(())
    }

    /// The aggregate value.
    pub fn value(&self) -> Value {
        if !self.seen {
            return Value::Null;
        }
        match &self.state {
            SumState::Int(value) => match i64::try_from(*value) {
                Ok(value) => Value::Int(value),
                Err(_) => Value::Float(*value as f64),
            },
            SumState::Exact(value) => Value::Float(exact_to_f64(value)),
        }
    }

    fn add_int(&mut self, value: i64) {
        if let SumState::Int(sum) = &mut self.state
            && let Some(next) = sum.checked_add(value as i128)
        {
            *sum = next;
            return;
        }
        let mut exact = self.state.to_exact();
        exact += BigInt::from(value) << SCALE_BITS;
        self.state = SumState::Exact(exact);
    }

    fn add_exact(&mut self, value: BigInt) {
        let mut exact = self.state.to_exact();
        exact += value;
        self.state = SumState::Exact(exact);
    }

    fn as_f64(&self) -> f64 {
        match &self.state {
            SumState::Int(value) => *value as f64,
            SumState::Exact(value) => exact_to_f64(value),
        }
    }

    fn encode_state(&self, out: &mut Vec<u8>) {
        write_bool(out, self.seen);
        match &self.state {
            SumState::Int(value) => {
                write_u8(out, 0);
                crate::codec::write_bytes(out, &value.to_le_bytes());
            }
            SumState::Exact(value) => {
                write_u8(out, 1);
                write_bigint(out, value);
            }
        }
    }

    fn decode_state(cursor: &mut Cursor<'_>) -> Result<Self> {
        let seen = cursor.read_u8()?;
        if seen > 1 {
            return Err(PlanError::InvalidState(format!(
                "invalid sum presence tag {seen}"
            )));
        }
        let seen = seen == 1;
        let mode = cursor.read_u8()?;
        let state = match mode {
            0 => SumState::Int(read_i128_raw(cursor)?),
            1 => SumState::Exact(read_bigint(cursor, "sum state")?),
            mode => {
                return Err(PlanError::InvalidState(format!(
                    "unknown sum state mode {mode}"
                )));
            }
        };
        if !seen && !state.is_zero() {
            return Err(PlanError::InvalidState(
                "sum state is non-zero but marked unseen".to_owned(),
            ));
        }
        Ok(Self { seen, state })
    }
}

/// Count aggregate.
#[derive(Clone, Debug, PartialEq)]
pub struct CountAccumulator {
    count: u64,
}

impl Default for CountAccumulator {
    fn default() -> Self {
        Self::new()
    }
}

impl CountAccumulator {
    /// Create an empty counter.
    pub const fn new() -> Self {
        Self { count: 0 }
    }

    /// Number of non-null inputs seen.
    pub const fn count(&self) -> u64 {
        self.count
    }

    /// Count any non-null value. Null is ignored.
    pub fn add(&mut self, value: Value) -> Result<()> {
        if !value.is_null() {
            self.count = self.count.saturating_add(1);
        }
        Ok(())
    }

    /// Merge another counter. Saturating to keep the operation total.
    pub fn merge(&mut self, other: &Self) -> Result<()> {
        self.count = self.count.saturating_add(other.count);
        Ok(())
    }

    /// Aggregate value. Counts larger than `i64::MAX` saturate to `i64::MAX`.
    pub fn value(&self) -> Value {
        Value::Int(i64::try_from(self.count).unwrap_or(i64::MAX))
    }
}

/// Minimum aggregate. Nulls are ignored; empty is `Null`.
#[derive(Clone, Debug, PartialEq)]
pub struct MinAccumulator {
    value: Option<Value>,
}

impl Default for MinAccumulator {
    fn default() -> Self {
        Self::new()
    }
}

impl MinAccumulator {
    /// Create an empty minimum.
    pub const fn new() -> Self {
        Self { value: None }
    }

    /// Add a value; null is ignored.
    pub fn add(&mut self, value: Value) -> Result<()> {
        if value.is_null() {
            return Ok(());
        }
        match &self.value {
            None => self.value = Some(value),
            Some(current) if value < *current => self.value = Some(value),
            Some(_) => {}
        }
        Ok(())
    }

    /// Merge another minimum.
    pub fn merge(&mut self, other: &Self) -> Result<()> {
        match (&self.value, &other.value) {
            (None, Some(value)) => self.value = Some(value.clone()),
            (Some(current), Some(value)) if value < current => {
                self.value = Some(value.clone());
            }
            _ => {}
        }
        Ok(())
    }

    /// Aggregate value, or `Null` when empty.
    pub fn value(&self) -> Value {
        self.value.clone().unwrap_or(Value::Null)
    }
}

/// Maximum aggregate. Nulls are ignored; empty is `Null`.
#[derive(Clone, Debug, PartialEq)]
pub struct MaxAccumulator {
    value: Option<Value>,
}

impl Default for MaxAccumulator {
    fn default() -> Self {
        Self::new()
    }
}

impl MaxAccumulator {
    /// Create an empty maximum.
    pub const fn new() -> Self {
        Self { value: None }
    }

    /// Add a value; null is ignored.
    pub fn add(&mut self, value: Value) -> Result<()> {
        if value.is_null() {
            return Ok(());
        }
        match &self.value {
            None => self.value = Some(value),
            Some(current) if value > *current => self.value = Some(value),
            Some(_) => {}
        }
        Ok(())
    }

    /// Merge another maximum.
    pub fn merge(&mut self, other: &Self) -> Result<()> {
        match (&self.value, &other.value) {
            (None, Some(value)) => self.value = Some(value.clone()),
            (Some(current), Some(value)) if value > current => {
                self.value = Some(value.clone());
            }
            _ => {}
        }
        Ok(())
    }

    /// Aggregate value, or `Null` when empty.
    pub fn value(&self) -> Value {
        self.value.clone().unwrap_or(Value::Null)
    }
}

/// Average aggregate, stored as exact sum divided by a non-null count.
#[derive(Clone, Debug, PartialEq)]
pub struct AvgAccumulator {
    sum: SumAccumulator,
    count: u64,
}

impl Default for AvgAccumulator {
    fn default() -> Self {
        Self::new()
    }
}

impl AvgAccumulator {
    /// Create an empty average.
    pub fn new() -> Self {
        Self {
            sum: SumAccumulator::new(),
            count: 0,
        }
    }

    /// Number of non-null inputs seen.
    pub const fn count(&self) -> u64 {
        self.count
    }

    /// Add one value; null is ignored and non-numeric values are rejected.
    pub fn add(&mut self, value: Value) -> Result<()> {
        if value.is_null() {
            return Ok(());
        }
        self.sum.add(value)?;
        self.count = self.count.saturating_add(1);
        Ok(())
    }

    /// Merge another average.
    pub fn merge(&mut self, other: &Self) -> Result<()> {
        self.sum.merge(&other.sum)?;
        self.count = self.count.saturating_add(other.count);
        Ok(())
    }

    /// Aggregate value; `Null` when empty, otherwise a `Float`.
    pub fn value(&self) -> Value {
        if self.count == 0 {
            return Value::Null;
        }
        Value::Float(self.sum.as_f64() / self.count as f64)
    }

    fn validate_parts(sum: &SumAccumulator, count: u64) -> Result<()> {
        if count > 0 && !sum.seen {
            return Err(PlanError::InvalidState(
                "avg has a positive count but no sum inputs".to_owned(),
            ));
        }
        Ok(())
    }
}

fn read_i128_raw(cursor: &mut Cursor<'_>) -> Result<i128> {
    let bytes = cursor.read_bytes("i128")?;
    if bytes.len() != 16 {
        return Err(PlanError::InvalidState(format!(
            "i128 state has {} bytes",
            bytes.len()
        )));
    }
    let mut array = [0u8; 16];
    array.copy_from_slice(bytes);
    Ok(i128::from_le_bytes(array))
}

/// Convert an integer to the exact scaled representation.
fn int_to_exact(value: i128) -> BigInt {
    BigInt::from(value) << SCALE_BITS
}

/// Convert a finite `f64` to an exact integer multiple of `2^-1074`.
fn float_to_exact(value: f64) -> Result<BigInt> {
    if !value.is_finite() {
        return Err(PlanError::NonFinite);
    }
    let bits = value.to_bits();
    let negative = (bits >> 63) != 0;
    let exponent_bits = ((bits >> 52) & 0x7ff) as i32;
    let fraction = bits & ((1u64 << 52) - 1);
    let (mantissa, exponent) = if exponent_bits == 0 {
        (fraction, -1074)
    } else {
        ((1u64 << 52) | fraction, exponent_bits - 1023 - 52)
    };
    let shift = exponent + SCALE_BITS as i32;
    debug_assert!(shift >= 0);
    let mut exact = BigInt::from(mantissa) << (shift as u32);
    if negative {
        exact = -exact;
    }
    Ok(exact)
}

/// Convert an exact integer multiple of `2^-1074` to the nearest `f64`
/// (round-to-nearest, ties-to-even). The input is produced by sums of finite
/// `f64`s, but sums can legitimately overflow to infinity.
fn exact_to_f64(value: &BigInt) -> f64 {
    if value.is_zero() {
        return 0.0;
    }
    let negative = value.sign() == Sign::Minus;
    let magnitude: &BigUint = value.magnitude();
    let bit_length = magnitude.bits();
    let finite = |number: f64| if negative { -number } else { number };

    if bit_length <= 53 {
        let mantissa = magnitude.to_u64().unwrap_or(0);
        return finite((mantissa as f64) * f64::from_bits(1));
    }

    let shift = bit_length - 53;
    let quotient = magnitude >> shift;
    let quotient_u64 = quotient.to_u64().unwrap_or(0);
    let remainder = magnitude.clone() - (&quotient << shift);
    let half = BigUint::one() << (shift - 1);
    let round_up = remainder > half || (remainder == half && (quotient_u64 & 1) == 1);
    let mut rounded = quotient_u64;
    let mut exponent = shift as i64 - SCALE_BITS as i64;
    if round_up {
        rounded += 1;
    }
    if rounded == (1u64 << 53) {
        rounded >>= 1;
        exponent += 1;
    }

    let leading_bits = 64 - rounded.leading_zeros() as i64;
    let unbiased_exponent = exponent + leading_bits - 1;
    if unbiased_exponent > 1023 {
        return if negative {
            f64::NEG_INFINITY
        } else {
            f64::INFINITY
        };
    }
    if rounded == 0 {
        return 0.0;
    }

    finite((rounded as f64) * pow2(exponent))
}

/// Exact power of two as an `f64`, including subnormals.
fn pow2(exponent: i64) -> f64 {
    if exponent > 1023 {
        f64::INFINITY
    } else if exponent >= -1022 {
        f64::from_bits(((exponent + 1023) as u64) << 52)
    } else if exponent >= -1074 {
        f64::from_bits(1u64 << ((exponent + 1074) as u32))
    } else {
        0.0
    }
}
