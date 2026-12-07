//! NDJSON parsing and the event type handed to the shard sink.

use aggbalancer_core::ShardId;
use aggbalancer_plan::{Event as PlanEvent, Row, Value as PlanValue};
use aggbalancer_wal::Record;
use serde_json::{Map, Value};
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;

use crate::error::IngestError;

/// One parsed event.
///
/// `payload` is the complete original JSON object, exactly as it appeared on
/// the line (without leading/trailing whitespace or the newline). Issue #16 can
/// therefore store the raw event without re-encoding it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IngestEvent {
    /// Event time in milliseconds since the Unix epoch.
    pub time_ms: i64,
    /// Event id from `id` or `event_id`, when present.
    pub event_id: Option<String>,
    /// The complete event object as compactly preserved JSON bytes.
    pub payload: Vec<u8>,
}

impl IngestEvent {
    /// Create an event.
    pub fn new(time_ms: i64, event_id: Option<String>, payload: impl Into<Vec<u8>>) -> Self {
        Self {
            time_ms,
            event_id,
            payload: payload.into(),
        }
    }

    /// The event id as bytes, for the WAL record format.
    pub fn event_id_bytes(&self) -> Option<Vec<u8>> {
        self.event_id.as_ref().map(|id| id.as_bytes().to_vec())
    }

    /// Convert to the WAL record shape. The caller supplies the shard; the WAL
    /// assigns `seq` on append.
    pub fn to_record(&self, shard: ShardId) -> Record {
        Record {
            shard,
            seq: 0,
            event_time_ms: self.time_ms,
            event_id: self.event_id_bytes(),
            payload: self.payload.clone(),
        }
    }

    /// Parse the payload into a plan event whose row contains the top-level
    /// object fields.
    ///
    /// Arrays and nested objects are represented as their JSON text because the
    /// plan `Value` type is scalar. This is a convenience for the shard
    /// lifecycle; ingest itself does not interpret field types.
    pub fn to_plan_event(&self) -> Result<PlanEvent, IngestError> {
        let value: Value =
            serde_json::from_slice(&self.payload).map_err(|error| IngestError::Internal {
                message: format!("event payload is not valid JSON: {error}"),
            })?;
        let object = value.as_object().ok_or_else(|| IngestError::Internal {
            message: "event payload is not a JSON object".to_owned(),
        })?;
        let mut row = Row::new();
        for (key, value) in object {
            row.insert(key.clone(), json_to_plan_value(value));
        }
        Ok(PlanEvent::new(self.time_ms, row))
    }
}

fn json_to_plan_value(value: &Value) -> PlanValue {
    match value {
        Value::Null => PlanValue::Null,
        Value::Bool(value) => PlanValue::Bool(*value),
        Value::Number(number) => match number.as_i64() {
            Some(value) => PlanValue::Int(value),
            None => number
                .as_f64()
                .map(PlanValue::Float)
                .unwrap_or(PlanValue::Null),
        },
        Value::String(value) => PlanValue::Str(value.clone()),
        Value::Array(_) | Value::Object(_) => PlanValue::Str(value.to_string()),
    }
}

/// Parses a complete NDJSON body.
///
/// Non-empty lines must be JSON objects. Blank and whitespace-only lines are
/// ignored. Every error carries the one-based line number and the zero-based
/// byte offset of the start of the offending line.
pub(crate) fn parse_batch(body: &[u8], max_lines: usize) -> Result<Vec<IngestEvent>, IngestError> {
    let mut events = Vec::new();
    let mut offset = 0usize;
    let mut non_empty_lines = 0usize;

    for (index, raw_line) in body.split(|byte| *byte == b'\n').enumerate() {
        let line_number = index + 1;
        let line_start = offset;
        offset = offset.saturating_add(raw_line.len()).saturating_add(1); // the '\n'; harmless for the final slice

        let line = trim_ascii_whitespace(raw_line);
        if line.is_empty() {
            continue;
        }

        non_empty_lines += 1;
        if non_empty_lines > max_lines {
            return Err(IngestError::TooManyLines {
                lines: non_empty_lines,
                max_lines,
            });
        }

        let text = std::str::from_utf8(line).map_err(|error| IngestError::MalformedEvent {
            line: line_number,
            byte_offset: line_start,
            message: format!("invalid UTF-8: {error}"),
        })?;

        let value: Value =
            serde_json::from_str(text).map_err(|error| IngestError::MalformedEvent {
                line: line_number,
                byte_offset: line_start,
                message: error.to_string(),
            })?;
        let object = value
            .as_object()
            .ok_or_else(|| IngestError::MalformedEvent {
                line: line_number,
                byte_offset: line_start,
                message: "expected a JSON object".to_owned(),
            })?;

        let timestamp = object
            .get("ts")
            .ok_or_else(|| IngestError::MalformedEvent {
                line: line_number,
                byte_offset: line_start,
                message: "missing `ts`".to_owned(),
            })?;
        let time_ms =
            parse_timestamp(timestamp).map_err(|message| IngestError::MalformedEvent {
                line: line_number,
                byte_offset: line_start,
                message,
            })?;
        let event_id = parse_event_id(object).map_err(|message| IngestError::MalformedEvent {
            line: line_number,
            byte_offset: line_start,
            message,
        })?;

        events.push(IngestEvent {
            time_ms,
            event_id,
            payload: line.to_vec(),
        });
    }

    Ok(events)
}

fn parse_timestamp(value: &Value) -> Result<i64, String> {
    match value {
        Value::Number(number) => {
            if let Some(millis) = number.as_i64() {
                return Ok(millis);
            }
            let millis = number
                .as_f64()
                .ok_or_else(|| "`ts` number is not representable as milliseconds".to_owned())?;
            if !millis.is_finite() || millis < i64::MIN as f64 || millis > i64::MAX as f64 {
                return Err("`ts` number is out of range for milliseconds".to_owned());
            }
            Ok(millis as i64)
        }
        Value::String(text) => OffsetDateTime::parse(text, &Rfc3339)
            .map(|parsed| (parsed.unix_timestamp_nanos() / 1_000_000) as i64)
            .map_err(|error| format!("`ts` is not a valid RFC 3339 timestamp: {error}")),
        _ => Err("`ts` must be numeric milliseconds or an RFC 3339 string".to_owned()),
    }
}

fn parse_event_id(object: &Map<String, Value>) -> Result<Option<String>, String> {
    for key in ["id", "event_id"] {
        match object.get(key) {
            None | Some(Value::Null) => continue,
            Some(Value::String(id)) => return Ok(Some(id.clone())),
            Some(_) => return Err(format!("`{key}` must be a string")),
        }
    }
    Ok(None)
}

fn trim_ascii_whitespace(bytes: &[u8]) -> &[u8] {
    let start = bytes
        .iter()
        .position(|byte| !byte.is_ascii_whitespace())
        .unwrap_or(bytes.len());
    let end = bytes
        .iter()
        .rposition(|byte| !byte.is_ascii_whitespace())
        .map(|index| index + 1)
        .unwrap_or(start);
    &bytes[start..end]
}
