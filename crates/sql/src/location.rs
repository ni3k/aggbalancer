//! Source locations.
//!
//! A location combines the byte offset used by [`crate::SqlError`] with the
//! one-based line and column shown to users. Offsets are bytes into the UTF-8
//! source; columns count Unicode scalar values.

/// A position in the SQL source.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Location {
    /// Byte offset from the start of the source.
    pub offset: usize,
    /// One-based line number.
    pub line: usize,
    /// One-based column number, counted in Unicode scalar values.
    pub column: usize,
}

impl Location {
    /// Create a location.
    pub const fn new(offset: usize, line: usize, column: usize) -> Self {
        Self {
            offset,
            line,
            column,
        }
    }

    /// A synthetic location used for values that did not come from source.
    pub const fn origin() -> Self {
        Self::new(0, 1, 1)
    }
}

impl Default for Location {
    fn default() -> Self {
        Self::origin()
    }
}
