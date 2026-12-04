//! Small, explicit binary codec shared by accumulators and engine snapshots.
//!
//! The encoding is little-endian and length-prefixed. It is deliberately
//! versioned by its callers (`Accumulator` tags and the engine snapshot magic)
//! so that recovery code can reject unknown data instead of guessing.

use num_bigint::BigInt;

use crate::error::{PlanError, Result};
use crate::value::Value;

/// A bounds-checked read cursor. Every read returns a typed error rather than
/// panicking, which is what makes `deserialize`/`restore_state` safe on
/// arbitrary input.
pub(crate) struct Cursor<'a> {
    data: &'a [u8],
    position: usize,
}

impl<'a> Cursor<'a> {
    pub(crate) fn new(data: &'a [u8]) -> Self {
        Self { data, position: 0 }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.position == self.data.len()
    }

    pub(crate) fn remaining(&self) -> usize {
        self.data.len().saturating_sub(self.position)
    }

    fn take(&mut self, count: usize, what: &str) -> Result<&'a [u8]> {
        let end = self
            .position
            .checked_add(count)
            .ok_or_else(|| PlanError::InvalidState(format!("length overflow reading {what}")))?;
        if end > self.data.len() {
            return Err(PlanError::InvalidState(format!(
                "truncated {what}: need {count} bytes, have {}",
                self.remaining()
            )));
        }
        let slice = &self.data[self.position..end];
        self.position = end;
        Ok(slice)
    }

    pub(crate) fn read_u8(&mut self) -> Result<u8> {
        let bytes = self.take(1, "u8")?;
        Ok(bytes[0])
    }

    pub(crate) fn read_bool(&mut self) -> Result<bool> {
        match self.read_u8()? {
            0 => Ok(false),
            1 => Ok(true),
            other => Err(PlanError::InvalidState(format!(
                "invalid boolean tag {other}"
            ))),
        }
    }

    pub(crate) fn read_u64(&mut self) -> Result<u64> {
        let bytes = self.take(8, "u64")?;
        let mut array = [0u8; 8];
        array.copy_from_slice(bytes);
        Ok(u64::from_le_bytes(array))
    }

    pub(crate) fn read_i64(&mut self) -> Result<i64> {
        let bytes = self.take(8, "i64")?;
        let mut array = [0u8; 8];
        array.copy_from_slice(bytes);
        Ok(i64::from_le_bytes(array))
    }

    /// Read a u64-prefixed byte string.
    pub(crate) fn read_bytes(&mut self, what: &str) -> Result<&'a [u8]> {
        let length = self.read_u64()?;
        let length = usize::try_from(length)
            .map_err(|_| PlanError::InvalidState(format!("length too large in {what}")))?;
        self.take(length, what)
    }

    pub(crate) fn read_string(&mut self, what: &str) -> Result<String> {
        let bytes = self.read_bytes(what)?;
        std::str::from_utf8(bytes)
            .map(str::to_owned)
            .map_err(|_| PlanError::InvalidState(format!("invalid UTF-8 in {what}")))
    }
}

pub(crate) fn write_u8(out: &mut Vec<u8>, value: u8) {
    out.push(value);
}

pub(crate) fn write_bool(out: &mut Vec<u8>, value: bool) {
    out.push(u8::from(value));
}

pub(crate) fn write_u64(out: &mut Vec<u8>, value: u64) {
    out.extend_from_slice(&value.to_le_bytes());
}

pub(crate) fn write_i64(out: &mut Vec<u8>, value: i64) {
    out.extend_from_slice(&value.to_le_bytes());
}

/// Write a u64-prefixed byte string.
pub(crate) fn write_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    write_u64(out, bytes.len() as u64);
    out.extend_from_slice(bytes);
}

/// Write a u64-prefixed UTF-8 string.
pub(crate) fn write_string(out: &mut Vec<u8>, value: &str) {
    write_bytes(out, value.as_bytes());
}

/// Canonical float bits used on the wire: all NaNs share one representation and
/// `-0.0` is normalized to `+0.0` because the two are equal under [`Value`].
fn canonical_float_bits(value: f64) -> u64 {
    if value.is_nan() {
        f64::NAN.to_bits()
    } else if value == 0.0 {
        0.0f64.to_bits()
    } else {
        value.to_bits()
    }
}

/// Encode a value. The tag bytes are stable:
/// `0 Null, 1 Int, 2 Float, 3 Str, 4 Bool, 5 Timestamp`.
pub(crate) fn write_value(out: &mut Vec<u8>, value: &Value) {
    match value {
        Value::Null => write_u8(out, 0),
        Value::Int(number) => {
            write_u8(out, 1);
            write_i64(out, *number);
        }
        Value::Float(number) => {
            write_u8(out, 2);
            write_u64(out, canonical_float_bits(*number));
        }
        Value::Str(text) => {
            write_u8(out, 3);
            write_string(out, text);
        }
        Value::Bool(flag) => {
            write_u8(out, 4);
            write_bool(out, *flag);
        }
        Value::Timestamp(millis) => {
            write_u8(out, 5);
            write_i64(out, *millis);
        }
    }
}

/// Decode a value written by [`write_value`].
pub(crate) fn read_value(cursor: &mut Cursor<'_>) -> Result<Value> {
    match cursor.read_u8()? {
        0 => Ok(Value::Null),
        1 => Ok(Value::Int(cursor.read_i64()?)),
        2 => Ok(Value::Float(f64::from_bits(cursor.read_u64()?))),
        3 => Ok(Value::Str(cursor.read_string("string value")?)),
        4 => Ok(Value::Bool(cursor.read_bool()?)),
        5 => Ok(Value::Timestamp(cursor.read_i64()?)),
        tag => Err(PlanError::InvalidState(format!("unknown value tag {tag}"))),
    }
}

/// Encode an optional value (used by `min`/`max`).
pub(crate) fn write_optional_value(out: &mut Vec<u8>, value: &Option<Value>) {
    match value {
        Some(value) => {
            write_u8(out, 1);
            write_value(out, value);
        }
        None => write_u8(out, 0),
    }
}

/// Decode an optional value.
pub(crate) fn read_optional_value(cursor: &mut Cursor<'_>) -> Result<Option<Value>> {
    match cursor.read_u8()? {
        0 => Ok(None),
        1 => Ok(Some(read_value(cursor)?)),
        tag => Err(PlanError::InvalidState(format!(
            "invalid presence tag {tag}"
        ))),
    }
}

/// Encode a `BigInt` as u64-prefixed signed little-endian bytes.
pub(crate) fn write_bigint(out: &mut Vec<u8>, value: &BigInt) {
    write_bytes(out, &value.to_signed_bytes_le());
}

/// Decode a `BigInt` written by [`write_bigint`].
pub(crate) fn read_bigint(cursor: &mut Cursor<'_>, what: &str) -> Result<BigInt> {
    let bytes = cursor.read_bytes(what)?;
    Ok(BigInt::from_signed_bytes_le(bytes))
}
