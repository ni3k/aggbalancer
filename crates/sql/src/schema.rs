//! Stream schemas and the catalog used to resolve views.

use std::collections::{BTreeMap, BTreeSet};

use crate::ast::Statement;
use crate::error::SqlError;
use crate::location::Location;

/// Column types available in the v0 SQL subset.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ColumnType {
    /// UTF-8 string.
    String,
    /// 64-bit signed integer.
    Int,
    /// 64-bit float.
    Double,
    /// Boolean.
    Bool,
    /// Milliseconds since the Unix epoch.
    Timestamp,
}

impl ColumnType {
    /// Resolve a type keyword case-insensitively.
    pub fn from_keyword(keyword: &str) -> Option<Self> {
        if keyword.eq_ignore_ascii_case("STRING") {
            Some(Self::String)
        } else if keyword.eq_ignore_ascii_case("INT") {
            Some(Self::Int)
        } else if keyword.eq_ignore_ascii_case("DOUBLE") {
            Some(Self::Double)
        } else if keyword.eq_ignore_ascii_case("BOOL") {
            Some(Self::Bool)
        } else if keyword.eq_ignore_ascii_case("TIMESTAMP") {
            Some(Self::Timestamp)
        } else {
            None
        }
    }

    /// SQL spelling used in diagnostics.
    pub const fn name(self) -> &'static str {
        match self {
            Self::String => "STRING",
            Self::Int => "INT",
            Self::Double => "DOUBLE",
            Self::Bool => "BOOL",
            Self::Timestamp => "TIMESTAMP",
        }
    }

    /// True for `INT` and `DOUBLE`.
    pub const fn is_numeric(self) -> bool {
        matches!(self, Self::Int | Self::Double)
    }
}

/// One column in a stream schema.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Column {
    /// Column name, case preserved.
    pub name: String,
    /// Column type.
    pub ty: ColumnType,
    /// Where the column name appears in the statement.
    pub location: Location,
}

impl Column {
    /// Create a column.
    pub fn new(name: impl Into<String>, ty: ColumnType, location: Location) -> Self {
        Self {
            name: name.into(),
            ty,
            location,
        }
    }
}

/// A validated stream schema.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Schema {
    /// Columns in declaration order.
    pub columns: Vec<Column>,
}

impl Schema {
    /// Build a schema, rejecting duplicate column names.
    pub fn new(columns: Vec<Column>) -> Result<Self, SqlError> {
        let mut seen = BTreeSet::new();
        for column in &columns {
            if !seen.insert(column.name.clone()) {
                return Err(SqlError::new(
                    format!("duplicate column '{}'", column.name),
                    column.location,
                ));
            }
        }
        Ok(Self { columns })
    }

    /// Columns in declaration order.
    pub fn columns(&self) -> &[Column] {
        &self.columns
    }

    /// Number of columns.
    pub fn len(&self) -> usize {
        self.columns.len()
    }

    /// True when the schema has no columns.
    pub fn is_empty(&self) -> bool {
        self.columns.is_empty()
    }

    /// Look up a column by exact name. Identifier case is preserved, so lookup
    /// is exact.
    pub fn column(&self, name: &str) -> Option<&Column> {
        self.columns.iter().find(|column| column.name == name)
    }

    /// Look up a column type by exact name.
    pub fn column_type(&self, name: &str) -> Option<ColumnType> {
        self.column(name).map(|column| column.ty)
    }

    /// True when the schema contains a column with this exact name.
    pub fn contains(&self, name: &str) -> bool {
        self.column(name).is_some()
    }
}

/// A catalog of known streams.
///
/// Backed by a `BTreeMap`, so iteration order is deterministic and does not
/// depend on hash seeds.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Catalog {
    streams: BTreeMap<String, Schema>,
}

impl Catalog {
    /// Create an empty catalog.
    pub fn new() -> Self {
        Self::default()
    }

    /// Insert or replace a stream schema.
    pub fn insert(&mut self, name: impl Into<String>, schema: Schema) -> Option<Schema> {
        self.streams.insert(name.into(), schema)
    }

    /// Insert the schema from a `CREATE STREAM` statement.
    pub fn insert_stream(&mut self, stream: &crate::ast::CreateStream) -> Option<Schema> {
        self.insert(stream.name.clone(), stream.schema.clone())
    }

    /// Build a catalog from parsed statements, ignoring views.
    pub fn from_statements(statements: &[Statement]) -> Self {
        let mut catalog = Self::new();
        for statement in statements {
            if let Statement::CreateStream(stream) = statement {
                catalog.insert(stream.name.clone(), stream.schema.clone());
            }
        }
        catalog
    }

    /// Look up a stream by exact name.
    pub fn get(&self, name: &str) -> Option<&Schema> {
        self.streams.get(name)
    }

    /// True when the catalog contains this exact stream name.
    pub fn contains(&self, name: &str) -> bool {
        self.streams.contains_key(name)
    }

    /// Number of streams.
    pub fn len(&self) -> usize {
        self.streams.len()
    }

    /// True when the catalog has no streams.
    pub fn is_empty(&self) -> bool {
        self.streams.is_empty()
    }

    /// Stream names in deterministic order.
    pub fn names(&self) -> impl Iterator<Item = &str> {
        self.streams.keys().map(String::as_str)
    }

    /// Streams in deterministic name order.
    pub fn iter(&self) -> impl Iterator<Item = (&str, &Schema)> {
        self.streams
            .iter()
            .map(|(name, schema)| (name.as_str(), schema))
    }
}
