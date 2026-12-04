//! The shared record encoding from `docs/formats/wal.md`.
//!
//! A record body is the bytes after the local-WAL frame prefix. Its first field
//! is `record_len`, which counts every byte after that field. The body is padded
//! with zero bytes to an eight-byte boundary, and `record_len` includes that
//! padding. Consequently every frame body length is a multiple of eight, which
//! keeps each following record aligned.
//!
//! The padding is written as zeros but ignored when decoding. The format document
//! only says "padding to 8-byte alignment"; this crate resolves that as padding
//! the body (the bytes after `record_len`) to a multiple of eight, since the
//! document defines `record_len` as the number of bytes after itself.

use crate::Record;
use crate::error::WalError;

/// `flags` bit 0: an event id follows.
pub const FLAG_EVENT_ID: u8 = 1;

/// Bytes in a record body before the optional event id and the payload:
/// `record_len` (4) + shard (4) + seq (8) + event_time_ms (8) + flags (1) +
/// payload_len (4).
pub const FIXED_BODY_LEN: usize = 4 + 4 + 8 + 8 + 1 + 4;

/// Largest event id representable by the on-disk `u16 event_id_len`.
pub const MAX_EVENT_ID_LEN: usize = u16::MAX as usize;

/// Largest payload representable by the on-disk `u32 payload_len`.
pub const MAX_PAYLOAD_LEN: usize = u32::MAX as usize;

fn corrupt(message: impl Into<String>) -> WalError {
    WalError::CorruptRecord(message.into())
}

fn align8(value: usize) -> Result<usize, WalError> {
    value
        .checked_add(7)
        .map(|padded| padded & !7)
        .ok_or_else(|| corrupt("record length overflows usize"))
}

fn need<'a>(body: &'a [u8], at: usize, len: usize, what: &str) -> Result<&'a [u8], WalError> {
    let end = at
        .checked_add(len)
        .ok_or_else(|| corrupt(format!("{what} offset overflows")))?;
    body.get(at..end)
        .ok_or_else(|| corrupt(format!("truncated {what}")))
}

fn read_u8(body: &[u8], at: usize, what: &str) -> Result<u8, WalError> {
    Ok(need(body, at, 1, what)?[0])
}

fn read_u16(body: &[u8], at: usize, what: &str) -> Result<u16, WalError> {
    let bytes = need(body, at, 2, what)?;
    Ok(u16::from_le_bytes([bytes[0], bytes[1]]))
}

fn read_u32(body: &[u8], at: usize, what: &str) -> Result<u32, WalError> {
    let bytes = need(body, at, 4, what)?;
    Ok(u32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]))
}

fn read_u64(body: &[u8], at: usize, what: &str) -> Result<u64, WalError> {
    let bytes = need(body, at, 8, what)?;
    Ok(u64::from_le_bytes([
        bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
    ]))
}

fn read_i64(body: &[u8], at: usize, what: &str) -> Result<i64, WalError> {
    Ok(read_u64(body, at, what)? as i64)
}

fn write_u16(body: &mut [u8], at: usize, value: u16) {
    body[at..at + 2].copy_from_slice(&value.to_le_bytes());
}

fn write_u32(body: &mut [u8], at: usize, value: u32) {
    body[at..at + 4].copy_from_slice(&value.to_le_bytes());
}

fn write_u64(body: &mut [u8], at: usize, value: u64) {
    body[at..at + 8].copy_from_slice(&value.to_le_bytes());
}

fn write_i64(body: &mut [u8], at: usize, value: i64) {
    write_u64(body, at, value as u64);
}

/// Returns the encoded body length of `record`, including alignment padding.
///
/// This performs the same field-width validation as [`encode_record`], so it can
/// be used to validate a batch before writing anything.
pub fn encoded_len(record: &Record) -> Result<usize, WalError> {
    let event_id_len = match &record.event_id {
        Some(id) => {
            if id.len() > MAX_EVENT_ID_LEN {
                return Err(WalError::FieldTooLarge {
                    field: "event_id",
                    size: id.len(),
                    max: MAX_EVENT_ID_LEN,
                });
            }
            // u16 length field plus the id itself.
            2usize
                .checked_add(id.len())
                .ok_or_else(|| corrupt("event id length overflows usize"))?
        }
        None => 0,
    };

    if record.payload.len() > MAX_PAYLOAD_LEN {
        return Err(WalError::FieldTooLarge {
            field: "payload",
            size: record.payload.len(),
            max: MAX_PAYLOAD_LEN,
        });
    }

    let raw = FIXED_BODY_LEN
        .checked_add(event_id_len)
        .and_then(|value| value.checked_add(record.payload.len()))
        .ok_or_else(|| corrupt("record length overflows usize"))?;
    let padded = align8(raw)?;

    if padded > u32::MAX as usize {
        return Err(WalError::FieldTooLarge {
            field: "record_len",
            size: padded,
            max: u32::MAX as usize,
        });
    }

    Ok(padded)
}

/// Encodes one record body using `record.seq`.
///
/// The caller normally gets this through [`crate::LocalWal::append`], which
/// assigns the sequence number before encoding.
pub fn encode_record(record: &Record) -> Result<Vec<u8>, WalError> {
    encode_record_with_seq(record, record.seq)
}

/// Encodes one record body, overriding the sequence number.
///
/// Used by the local WAL so it can allocate sequences without mutating the
/// caller's records.
pub(crate) fn encode_record_with_seq(record: &Record, seq: u64) -> Result<Vec<u8>, WalError> {
    let len = encoded_len(record)?;
    let mut body = vec![0u8; len];

    let mut at = 0;
    write_u32(&mut body, at, len as u32);
    at += 4;
    write_u32(&mut body, at, record.shard);
    at += 4;
    write_u64(&mut body, at, seq);
    at += 8;
    write_i64(&mut body, at, record.event_time_ms);
    at += 8;

    let flags = if record.event_id.is_some() {
        FLAG_EVENT_ID
    } else {
        0
    };
    body[at] = flags;
    at += 1;

    if let Some(id) = &record.event_id {
        write_u16(&mut body, at, id.len() as u16);
        at += 2;
        body[at..at + id.len()].copy_from_slice(id);
        at += id.len();
    }

    write_u32(&mut body, at, record.payload.len() as u32);
    at += 4;
    body[at..at + record.payload.len()].copy_from_slice(&record.payload);
    at += record.payload.len();

    debug_assert_eq!(align8(at).expect("validated length"), len);
    Ok(body)
}

/// Decodes one record body.
///
/// The body must be exactly one padded record (its `record_len` must equal
/// `body.len()`). Unknown flag bits and structurally invalid lengths are
/// rejected as [`WalError::CorruptRecord`].
pub fn decode_record(body: &[u8]) -> Result<Record, WalError> {
    let record_len = read_u32(body, 0, "record_len")? as usize;
    if record_len != body.len() {
        return Err(corrupt(format!(
            "record_len is {record_len} but frame body has {} bytes",
            body.len()
        )));
    }

    let mut at = 4;
    let shard = read_u32(body, at, "shard")?;
    at += 4;
    let seq = read_u64(body, at, "seq")?;
    at += 8;
    let event_time_ms = read_i64(body, at, "event_time_ms")?;
    at += 8;
    let flags = read_u8(body, at, "flags")?;
    at += 1;

    if flags & !FLAG_EVENT_ID != 0 {
        return Err(corrupt(format!("unsupported flags 0x{flags:02x}")));
    }

    let event_id = if flags & FLAG_EVENT_ID != 0 {
        let len = read_u16(body, at, "event_id_len")? as usize;
        at += 2;
        let bytes = need(body, at, len, "event_id")?;
        at += len;
        Some(bytes.to_vec())
    } else {
        None
    };

    let payload_len = read_u32(body, at, "payload_len")? as usize;
    at += 4;
    let payload = need(body, at, payload_len, "payload")?.to_vec();
    at += payload_len;

    let padded = align8(at)?;
    if padded != body.len() {
        return Err(corrupt(format!(
            "record content is {at} bytes but padded body is {} bytes",
            body.len()
        )));
    }

    Ok(Record {
        shard,
        seq,
        event_time_ms,
        event_id,
        payload,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> Record {
        Record {
            shard: 7,
            seq: 42,
            event_time_ms: 1_700_000_000_123,
            event_id: Some(b"event-1".to_vec()),
            payload: b"hello wal".to_vec(),
        }
    }

    #[test]
    fn crc_is_crc32c_not_crc32_iso_hdlc() {
        // The Castagnoli check value. CRC-32/ISO-HDLC would be 0xCBF43926.
        assert_eq!(crc32c::crc32c(b"123456789"), 0xE306_9283);
    }

    #[test]
    fn round_trips_record() {
        let record = sample();
        let body = encode_record(&record).unwrap();
        assert_eq!(body.len() as u32, encoded_len(&record).unwrap() as u32);
        assert_eq!(body.len() % 8, 0);
        assert_eq!(decode_record(&body).unwrap(), record);
    }

    #[test]
    fn round_trips_empty_payload_and_empty_event_id() {
        let record = Record {
            shard: 0,
            seq: 0,
            event_time_ms: -1,
            event_id: Some(Vec::new()),
            payload: Vec::new(),
        };
        let body = encode_record(&record).unwrap();
        assert_eq!(body.len(), 32);
        assert_eq!(decode_record(&body).unwrap(), record);
    }

    #[test]
    fn rejects_wrong_record_len() {
        let record = sample();
        let mut body = encode_record(&record).unwrap();
        body[0] = body[0].wrapping_sub(8);
        assert!(matches!(
            decode_record(&body),
            Err(WalError::CorruptRecord(_))
        ));
    }

    #[test]
    fn rejects_unknown_flags() {
        let record = sample();
        let mut body = encode_record(&record).unwrap();
        // flags live after record_len, shard, seq and event_time_ms.
        body[24] |= 0b1000_0000;
        assert!(matches!(
            decode_record(&body),
            Err(WalError::CorruptRecord(_))
        ));
    }

    #[test]
    fn encoded_len_matches_all_alignment_cases() {
        for payload_len in 0..24 {
            for id_len in [None, Some(0usize), Some(1), Some(9)] {
                let record = Record {
                    shard: 1,
                    seq: 2,
                    event_time_ms: 3,
                    event_id: id_len.map(|len| vec![0xab; len]),
                    payload: vec![0xcd; payload_len],
                };
                let body = encode_record(&record).unwrap();
                assert_eq!(body.len(), encoded_len(&record).unwrap());
                assert_eq!(body.len() % 8, 0);
                assert_eq!(decode_record(&body).unwrap(), record);
            }
        }
    }
}
