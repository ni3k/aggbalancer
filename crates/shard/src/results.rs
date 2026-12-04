//! Closed-window result objects (`results/<view>/<shard>/<window>`).
//!
//! # Key encoding
//!
//! One object holds every group of one closed window. Its key is:
//!
//! ```text
//! results/<view>/<shard>/<window_start>
//! ```
//!
//! `window_start` is a fixed-width, zero-padded decimal:
//!
//! * non-negative values are 20 digits (`5` -> `00000000000000000005`);
//! * negative values are `-` followed by the zero-padded magnitude in 19
//!   digits (`-5` -> `-0000000000000000005`), which also fits `i64::MIN`.
//!
//! Positive keys stay in numeric order lexicographically. Keys for negative
//! starts are still distinct and stable, but their lexical order is not
//! numeric (`-10` sorts before `-2`). Queries therefore parse the segment and
//! sort by the `i64`, never by the key string.
//!
//! # Body
//!
//! The body is canonical JSON. Its row list is sorted by the group key using
//! [`aggbalancer_plan::Value`]'s total order, and result columns inside a row
//! are sorted by name. Each row carries its group values and its output
//! columns, so a row is identified by `(view, window_start, group)`.
//!
//! [`Value`] has no serde implementation in the plan crate, so results use a
//! small tagged codec:
//!
//! ```json
//! {"t":"int","v":42}
//! {"t":"float","v":1.5}
//! {"t":"str","v":"hello"}
//! {"t":"bool","v":true}
//! {"t":"timestamp","v":1700000000000}
//! {"t":"null"}
//! ```
//!
//! JSON has no representation for non-finite floats. They are encoded
//! explicitly as strings in the `v` field: `"NaN"`, `"Infinity"` and
//! `"-Infinity"`. Finite floats (including `-0.0`) remain JSON numbers. All
//! variants, including the non-finite floats, round trip through this codec.
//!
//! Writes are idempotent. A write merges rows by group into an existing window
//! object, re-sorts, and renders the same canonical bytes. Re-emitting an
//! unchanged window therefore leaves both the stored bytes and the object's
//! etag untouched; repeated recovery cannot duplicate rows or counts.

use std::borrow::Borrow;
use std::collections::BTreeMap;
use std::fmt;

use aggbalancer_core::{ObjectStore, ShardId, StoreError};
use aggbalancer_plan::{OutputRow, Row, Value};
use serde::de::{self, Deserializer, Visitor};
use serde::ser::Serializer;
use serde::{Deserialize, Serialize};
use thiserror::Error;

/// Prefix of every closed-window result object.
pub const RESULTS_PREFIX: &str = "results/";

/// Version of the on-object JSON format.
pub const RESULT_FORMAT_VERSION: u32 = 1;

/// Typed failures while writing or reading result objects.
#[derive(Debug, Error)]
pub enum ResultError {
    /// The underlying object store failed.
    #[error("object store: {0}")]
    Store(#[from] StoreError),

    /// The requested window object does not exist.
    #[error("result not found: {0}")]
    NotFound(String),

    /// The object is not valid JSON (a syntax or truncation error).
    #[error("invalid result JSON for {key}: {source}")]
    BadJson {
        /// Object key being decoded.
        key: String,
        /// Underlying serde error.
        #[source]
        source: serde_json::Error,
    },

    /// The JSON is well formed but does not match the result schema.
    #[error("invalid result schema for {key}: {message}")]
    BadSchema {
        /// Object key being decoded.
        key: String,
        /// What was wrong.
        message: String,
    },

    /// A row passed to the sink cannot be stored as a closed-window result.
    #[error("invalid result row: {0}")]
    InvalidRow(String),

    /// A result key does not have the expected shape.
    #[error("invalid result key: {0}")]
    InvalidKey(String),

    /// A view name cannot be used as a key component.
    #[error("invalid view name: {0}")]
    InvalidView(String),
}

/// Parsed components of a result object key.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResultKey {
    /// View name.
    pub view: String,
    /// Shard id.
    pub shard: ShardId,
    /// Window start in milliseconds.
    pub window_start: i64,
}

/// Encode the window-start key segment.
///
/// See the module docs for the negative-number convention.
pub fn encode_window_segment(window_start: i64) -> String {
    if window_start < 0 {
        format!("-{:019}", window_start.unsigned_abs())
    } else {
        format!("{window_start:020}")
    }
}

/// Parse a window-start key segment written by [`encode_window_segment`].
///
/// Leading zeroes are accepted so keys remain readable; the parsed value is
/// what identifies the window.
pub fn decode_window_segment(segment: &str) -> Option<i64> {
    let digits = segment.strip_prefix('-').unwrap_or(segment);
    if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    segment.parse::<i64>().ok()
}

/// Build the object key for one closed window.
pub fn result_key(view: &str, shard: ShardId, window_start: i64) -> String {
    format!(
        "{RESULTS_PREFIX}{view}/{shard}/{}",
        encode_window_segment(window_start)
    )
}

/// Parse a result key into its components.
///
/// The view component may itself contain `/` for forward compatibility with
/// namespaced views; the final two components are always shard and window.
pub fn parse_result_key(key: &str) -> Option<ResultKey> {
    let rest = key.strip_prefix(RESULTS_PREFIX)?;
    let (view_and_shard, window) = rest.rsplit_once('/')?;
    let (view, shard) = view_and_shard.rsplit_once('/')?;
    if view.is_empty() {
        return None;
    }
    Some(ResultKey {
        view: view.to_owned(),
        shard: shard.parse().ok()?,
        window_start: decode_window_segment(window)?,
    })
}

/// Writer for closed-window result objects over an object store.
#[derive(Clone, Debug)]
pub struct ResultSink<S> {
    store: S,
    shard: ShardId,
}

impl<S> ResultSink<S> {
    /// Create a sink for one shard. `store` may be an owned store or a cheap
    /// clone such as `MemoryStore`; it is moved into the sink.
    pub const fn new(store: S, shard: ShardId) -> Self {
        Self { store, shard }
    }

    /// Shard id this sink writes.
    pub const fn shard(&self) -> ShardId {
        self.shard
    }

    /// Borrow the underlying store.
    pub const fn store(&self) -> &S {
        &self.store
    }

    /// Consume the sink and return the store.
    pub fn into_store(self) -> S {
        self.store
    }
}

impl<S: ObjectStore> ResultSink<S> {
    /// Write one closed-window row.
    ///
    /// Existing groups in the same window are preserved; a group with the same
    /// key is replaced. Re-emitting the same row leaves the object unchanged.
    pub async fn write_closed(&self, row: impl Borrow<OutputRow>) -> Result<(), ResultError> {
        self.write_closed_batch([row.borrow()]).await
    }

    /// Write a batch of closed-window rows.
    ///
    /// Rows are grouped by `(view, window_start)` and merged into their window
    /// object. The operation is idempotent: rendering the same logical rows
    /// produces byte-identical JSON, so a re-emitted window neither duplicates
    /// rows nor changes the stored body.
    pub async fn write_closed_batch<I, R>(&self, rows: I) -> Result<(), ResultError>
    where
        I: IntoIterator<Item = R>,
        R: Borrow<OutputRow>,
    {
        write_batch_impl(&self.store, self.shard, rows).await
    }

    /// Read one closed window by view and window start.
    pub async fn read_closed(
        &self,
        view: &str,
        window_start: i64,
    ) -> Result<Vec<OutputRow>, ResultError> {
        self.read_closed_key(&result_key(view, self.shard, window_start))
            .await
    }

    /// Alias for [`ResultSink::read_closed`].
    pub async fn read_window(
        &self,
        view: &str,
        window_start: i64,
    ) -> Result<Vec<OutputRow>, ResultError> {
        self.read_closed(view, window_start).await
    }

    /// Read one closed window by its full object key.
    pub async fn read_closed_key(&self, key: &str) -> Result<Vec<OutputRow>, ResultError> {
        let Some(object) = self.store.get(key).await? else {
            return Err(ResultError::NotFound(key.to_owned()));
        };
        decode_window_body(key, &object.data)
    }
}

/// Encode a canonical result body.
///
/// Every row must belong to `view` and have `window_start` as its window. The
/// rows are deduplicated and sorted by group key.
pub fn encode_window_body(
    view: &str,
    window_start: i64,
    rows: &[OutputRow],
) -> Result<Vec<u8>, ResultError> {
    validate_view(view)?;
    let mut by_group: BTreeMap<Vec<Value>, OutputRow> = BTreeMap::new();
    for row in rows {
        if row.view != view {
            return Err(ResultError::InvalidRow(format!(
                "row belongs to view {:?}, not {view:?}",
                row.view
            )));
        }
        if row.window_start != Some(window_start) {
            return Err(ResultError::InvalidRow(format!(
                "row window start {:?} does not match {window_start}",
                row.window_start
            )));
        }
        by_group.insert(row.group.clone(), row.clone());
    }

    let window_end = by_group.values().next().and_then(|row| row.window_end);
    let stored_rows = by_group
        .into_values()
        .map(|row| StoredRow {
            group: row.group.iter().map(encode_value).collect(),
            values: row
                .values
                .into_iter()
                .map(|(name, value)| (name, encode_value(&value)))
                .collect(),
        })
        .collect();
    let file = StoredResultFile {
        version: RESULT_FORMAT_VERSION,
        view: view.to_owned(),
        window_start,
        window_end: WindowEnd(window_end),
        rows: stored_rows,
    };
    serde_json::to_vec(&file)
        .map_err(|source| ResultError::BadJson {
            key: result_key(view, 0, window_start),
            source,
        })
        .map(|mut bytes| {
            // A trailing newline makes objects pleasant to inspect without
            // affecting deterministic equality (we always add exactly one).
            bytes.push(b'\n');
            bytes
        })
}

/// Decode a result body previously written by [`encode_window_body`].
///
/// `key` is used for error messages and, when it has a valid result-key shape,
/// to reject a body whose view/window disagrees with its key.
pub fn decode_window_body(key: &str, bytes: &[u8]) -> Result<Vec<OutputRow>, ResultError> {
    let file: StoredResultFile = match serde_json::from_slice(bytes) {
        Ok(file) => file,
        Err(source) => {
            return Err(match source.classify() {
                serde_json::error::Category::Syntax | serde_json::error::Category::Eof => {
                    ResultError::BadJson {
                        key: key.to_owned(),
                        source,
                    }
                }
                _ => ResultError::BadSchema {
                    key: key.to_owned(),
                    message: source.to_string(),
                },
            });
        }
    };

    if file.version != RESULT_FORMAT_VERSION {
        return Err(ResultError::BadSchema {
            key: key.to_owned(),
            message: format!(
                "unsupported result format version {} (expected {RESULT_FORMAT_VERSION})",
                file.version
            ),
        });
    }
    if file.view.is_empty() || file.view.contains('/') {
        return Err(ResultError::BadSchema {
            key: key.to_owned(),
            message: format!("invalid view name {:?}", file.view),
        });
    }
    if let Some(parsed) = parse_result_key(key)
        && (parsed.view != file.view || parsed.window_start != file.window_start)
    {
        return Err(ResultError::BadSchema {
            key: key.to_owned(),
            message: format!(
                "body view/window ({:?}, {}) disagrees with key ({:?}, {})",
                file.view, file.window_start, parsed.view, parsed.window_start
            ),
        });
    }

    let mut by_group: BTreeMap<Vec<Value>, OutputRow> = BTreeMap::new();
    for stored in file.rows {
        let group = stored
            .group
            .iter()
            .map(decode_value)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|message| ResultError::BadSchema {
                key: key.to_owned(),
                message,
            })?;
        let mut values = Row::new();
        for (name, encoded) in stored.values {
            let value = decode_value(&encoded).map_err(|message| ResultError::BadSchema {
                key: key.to_owned(),
                message: format!("column {name:?}: {message}"),
            })?;
            values.insert(name, value);
        }
        let row = OutputRow {
            view: file.view.clone(),
            window_start: Some(file.window_start),
            window_end: file.window_end.0,
            group: group.clone(),
            values,
        };
        if by_group.insert(group, row).is_some() {
            return Err(ResultError::BadSchema {
                key: key.to_owned(),
                message: "duplicate group key in result body".to_owned(),
            });
        }
    }
    Ok(by_group.into_values().collect())
}

/// Free-function form of [`ResultSink::write_closed`] for a borrowed store.
pub async fn write_closed<S: ObjectStore + ?Sized>(
    store: &S,
    shard: ShardId,
    row: &OutputRow,
) -> Result<(), ResultError> {
    write_closed_batch(store, shard, [row]).await
}

/// Free-function form of [`ResultSink::read_closed`] for a borrowed store.
pub async fn read_closed<S: ObjectStore + ?Sized>(
    store: &S,
    shard: ShardId,
    view: &str,
    window_start: i64,
) -> Result<Vec<OutputRow>, ResultError> {
    read_closed_key(store, &result_key(view, shard, window_start)).await
}

/// Free-function form of [`ResultSink::read_closed_key`] for a borrowed store.
pub async fn read_closed_key<S: ObjectStore + ?Sized>(
    store: &S,
    key: &str,
) -> Result<Vec<OutputRow>, ResultError> {
    let Some(object) = store.get(key).await? else {
        return Err(ResultError::NotFound(key.to_owned()));
    };
    decode_window_body(key, &object.data)
}

/// Free-function form of [`ResultSink::write_closed_batch`] for a borrowed
/// store.
pub async fn write_closed_batch<S, I, R>(
    store: &S,
    shard: ShardId,
    rows: I,
) -> Result<(), ResultError>
where
    S: ObjectStore + ?Sized,
    I: IntoIterator<Item = R>,
    R: Borrow<OutputRow>,
{
    write_batch_impl(store, shard, rows).await
}

async fn write_batch_impl<S, I, R>(store: &S, shard: ShardId, rows: I) -> Result<(), ResultError>
where
    S: ObjectStore + ?Sized,
    I: IntoIterator<Item = R>,
    R: Borrow<OutputRow>,
{
    let mut grouped: BTreeMap<(String, i64), BTreeMap<Vec<Value>, OutputRow>> = BTreeMap::new();
    for row in rows {
        let row = row.borrow().clone();
        validate_write_row(&row)?;
        let window_start = row.window_start.expect("window start validated as present");
        grouped
            .entry((row.view.clone(), window_start))
            .or_default()
            .insert(row.group.clone(), row);
    }

    for ((view, window_start), new_rows) in grouped {
        let key = result_key(&view, shard, window_start);
        let existing = store.get(&key).await?;

        let mut merged = new_rows;
        if let Some(object) = &existing {
            for row in decode_window_body(&key, &object.data)? {
                // Newly emitted rows win over old values for the same group;
                // groups absent from this emission are retained.
                merged.entry(row.group.clone()).or_insert(row);
            }
        }

        let rows: Vec<OutputRow> = merged.into_values().collect();
        let body = encode_window_body(&view, window_start, &rows)?;
        if existing.as_ref().is_some_and(|object| object.data == body) {
            continue;
        }
        store.put(&key, body).await?;
    }
    Ok(())
}

fn validate_write_row(row: &OutputRow) -> Result<(), ResultError> {
    validate_view(&row.view)?;
    if row.window_start.is_none() {
        return Err(ResultError::InvalidRow(
            "closed result row has no window start".to_owned(),
        ));
    }
    Ok(())
}

fn validate_view(view: &str) -> Result<(), ResultError> {
    if view.is_empty() {
        return Err(ResultError::InvalidView(
            "view must not be empty".to_owned(),
        ));
    }
    if view.contains('/') {
        return Err(ResultError::InvalidView(format!(
            "view {view:?} must not contain '/'"
        )));
    }
    Ok(())
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct StoredResultFile {
    version: u32,
    view: String,
    window_start: i64,
    window_end: WindowEnd,
    rows: Vec<StoredRow>,
}

/// A required JSON field whose value may be `null`.
///
/// A plain `Option<i64>` would make serde accept a missing field as `None`;
/// the custom `Deserialize` uses `deserialize_any`, so the derive reports a
/// missing field while a present `null` still represents an unknown window end.
#[derive(Clone, Debug)]
struct WindowEnd(Option<i64>);

impl Serialize for WindowEnd {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        match self.0 {
            Some(value) => serializer.serialize_i64(value),
            None => serializer.serialize_none(),
        }
    }
}

impl<'de> Deserialize<'de> for WindowEnd {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        struct WindowEndVisitor;

        impl<'de> Visitor<'de> for WindowEndVisitor {
            type Value = WindowEnd;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("an integer window end or null")
            }

            fn visit_i64<E>(self, value: i64) -> Result<Self::Value, E>
            where
                E: de::Error,
            {
                Ok(WindowEnd(Some(value)))
            }

            fn visit_u64<E>(self, value: u64) -> Result<Self::Value, E>
            where
                E: de::Error,
            {
                i64::try_from(value)
                    .map(|value| WindowEnd(Some(value)))
                    .map_err(|_| E::custom("window end does not fit in i64"))
            }

            fn visit_none<E>(self) -> Result<Self::Value, E>
            where
                E: de::Error,
            {
                Ok(WindowEnd(None))
            }

            fn visit_unit<E>(self) -> Result<Self::Value, E>
            where
                E: de::Error,
            {
                Ok(WindowEnd(None))
            }

            fn visit_some<D>(self, deserializer: D) -> Result<Self::Value, D::Error>
            where
                D: Deserializer<'de>,
            {
                Deserialize::deserialize(deserializer).map(|value: i64| WindowEnd(Some(value)))
            }
        }

        deserializer.deserialize_any(WindowEndVisitor)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct StoredRow {
    group: Vec<EncodedValue>,
    values: BTreeMap<String, EncodedValue>,
}

/// Tagged JSON codec for [`Value`].
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(
    tag = "t",
    content = "v",
    rename_all = "lowercase",
    deny_unknown_fields
)]
enum EncodedValue {
    Int(i64),
    Float(serde_json::Value),
    Str(String),
    Bool(bool),
    Timestamp(i64),
    Null,
}

fn encode_value(value: &Value) -> EncodedValue {
    match value {
        Value::Null => EncodedValue::Null,
        Value::Int(number) => EncodedValue::Int(*number),
        Value::Float(number) => EncodedValue::Float(encode_float(*number)),
        Value::Str(text) => EncodedValue::Str(text.clone()),
        Value::Bool(flag) => EncodedValue::Bool(*flag),
        Value::Timestamp(millis) => EncodedValue::Timestamp(*millis),
    }
}

fn decode_value(value: &EncodedValue) -> Result<Value, String> {
    match value {
        EncodedValue::Null => Ok(Value::Null),
        EncodedValue::Int(number) => Ok(Value::Int(*number)),
        EncodedValue::Float(number) => decode_float(number).map(Value::Float),
        EncodedValue::Str(text) => Ok(Value::Str(text.clone())),
        EncodedValue::Bool(flag) => Ok(Value::Bool(*flag)),
        EncodedValue::Timestamp(millis) => Ok(Value::Timestamp(*millis)),
    }
}

fn encode_float(number: f64) -> serde_json::Value {
    if number.is_nan() {
        serde_json::Value::String("NaN".to_owned())
    } else if number == f64::INFINITY {
        serde_json::Value::String("Infinity".to_owned())
    } else if number == f64::NEG_INFINITY {
        serde_json::Value::String("-Infinity".to_owned())
    } else {
        serde_json::Number::from_f64(number)
            .map(serde_json::Value::Number)
            .unwrap_or(serde_json::Value::Null)
    }
}

fn decode_float(value: &serde_json::Value) -> Result<f64, String> {
    match value {
        serde_json::Value::Number(number) => number
            .as_f64()
            .ok_or_else(|| format!("number {number} cannot be represented as f64")),
        serde_json::Value::String(token) => match token.as_str() {
            "NaN" => Ok(f64::NAN),
            "Infinity" => Ok(f64::INFINITY),
            "-Infinity" => Ok(f64::NEG_INFINITY),
            other => Err(format!(
                "non-finite float token must be \"NaN\", \"Infinity\" or \"-Infinity\", got {other:?}"
            )),
        },
        other => Err(format!(
            "float payload must be a JSON number or non-finite token, got {}",
            json_type_name(other)
        )),
    }
}

fn json_type_name(value: &serde_json::Value) -> &'static str {
    match value {
        serde_json::Value::Null => "null",
        serde_json::Value::Bool(_) => "bool",
        serde_json::Value::Number(_) => "number",
        serde_json::Value::String(_) => "string",
        serde_json::Value::Array(_) => "array",
        serde_json::Value::Object(_) => "object",
    }
}
