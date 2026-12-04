//! Internally shared helpers.

/// A deterministic validator derived from a monotonically increasing write
/// version and the content hash.
///
/// The version changes on every successful write (even when the payload is
/// identical), while the hash ties the validator to the bytes. This matches the
/// "changes on write, stable while unchanged" requirement in the conformance
/// suite.
pub(crate) fn etag_for(version: u64, hash: u128) -> String {
    format!("v{version:016x}-{hash:032x}")
}

/// Stable hash of an object body.
pub(crate) fn content_hash(data: &[u8]) -> u128 {
    xxhash_rust::xxh3::xxh3_128(data)
}
