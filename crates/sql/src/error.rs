//! Typed SQL diagnostics.

use std::fmt;

use crate::location::Location;

/// An error produced while lexing, parsing or compiling SQL.
///
/// Every error carries the byte offset of the offending token, plus the
/// one-based line and column for display. The parser and compiler never panic
/// on malformed input.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SqlError {
    /// Human-readable description of the problem.
    pub message: String,
    /// Byte offset from the start of the SQL source.
    pub offset: usize,
    /// One-based line number.
    pub line: usize,
    /// One-based column number (Unicode scalar values).
    pub column: usize,
}

impl SqlError {
    /// Build an error at `location`.
    pub fn new(message: impl Into<String>, location: Location) -> Self {
        Self {
            message: message.into(),
            offset: location.offset,
            line: location.line,
            column: location.column,
        }
    }

    /// Build an error at a byte offset whose line and column are computed from
    /// `source`.
    pub fn at_offset(message: impl Into<String>, source: &str, offset: usize) -> Self {
        Self::new(message, location_at(source, offset))
    }
}

/// Compute a [`Location`] for a byte offset in `source`.
///
/// Offsets past the end of the input resolve to the end of the source.
pub fn location_at(source: &str, offset: usize) -> Location {
    let offset = offset.min(source.len());
    let mut line = 1;
    let mut column = 1;
    for (index, ch) in source.char_indices() {
        if index >= offset {
            break;
        }
        if ch == '\n' {
            line += 1;
            column = 1;
        } else {
            column += 1;
        }
    }
    Location::new(offset, line, column)
}

impl fmt::Display for SqlError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "{} at line {}, column {} (offset {})",
            self.message, self.line, self.column, self.offset
        )
    }
}

impl std::error::Error for SqlError {}
