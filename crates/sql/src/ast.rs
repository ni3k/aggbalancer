//! Abstract syntax tree for the v0 SQL subset.

use aggbalancer_plan::{AggregateFunc, StringFunction};

use crate::location::Location;

/// Binary operators understood by the parser.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum BinaryOp {
    /// Addition.
    Add,
    /// Subtraction.
    Sub,
    /// Multiplication.
    Mul,
    /// Division.
    Div,
    /// Remainder.
    Mod,
    /// Equality (`=`).
    Eq,
    /// Inequality (`<>` or `!=`).
    Ne,
    /// Less than.
    Lt,
    /// Less than or equal.
    Le,
    /// Greater than.
    Gt,
    /// Greater than or equal.
    Ge,
    /// Boolean conjunction.
    And,
    /// Boolean disjunction.
    Or,
}

impl BinaryOp {
    /// The operator as written in SQL.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Add => "+",
            Self::Sub => "-",
            Self::Mul => "*",
            Self::Div => "/",
            Self::Mod => "%",
            Self::Eq => "=",
            Self::Ne => "<>",
            Self::Lt => "<",
            Self::Le => "<=",
            Self::Gt => ">",
            Self::Ge => ">=",
            Self::And => "AND",
            Self::Or => "OR",
        }
    }
}

/// Unary operators understood by the parser.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum UnaryOp {
    /// Arithmetic negation.
    Neg,
    /// Boolean negation.
    Not,
}

impl UnaryOp {
    /// The operator as written in SQL.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Neg => "-",
            Self::Not => "NOT",
        }
    }
}

/// A scalar expression together with its source location.
///
/// Equality deliberately ignores [`Expr::location`], so two structurally equal
/// expressions compare equal wherever they appear in the input. Spans are kept
/// for diagnostics and can be inspected directly.
#[derive(Clone, Debug)]
pub struct Expr {
    /// Where the expression starts.
    pub location: Location,
    /// The expression itself.
    pub kind: ExprKind,
}

impl Expr {
    /// Build an expression.
    pub const fn new(location: Location, kind: ExprKind) -> Self {
        Self { location, kind }
    }

    /// Build a column reference.
    pub fn column(location: Location, name: impl Into<String>) -> Self {
        Self::new(location, ExprKind::Column(name.into()))
    }

    /// Build an integer literal.
    pub const fn integer(location: Location, value: i64) -> Self {
        Self::new(location, ExprKind::Int(value))
    }

    /// Byte offset of the expression.
    pub const fn offset(&self) -> usize {
        self.location.offset
    }

    /// True when the expression is a numeric literal.
    pub const fn as_integer(&self) -> Option<i64> {
        match self.kind {
            ExprKind::Int(value) => Some(value),
            _ => None,
        }
    }

    /// True when this is a bare column reference.
    pub fn as_column(&self) -> Option<&str> {
        match &self.kind {
            ExprKind::Column(name) => Some(name),
            _ => None,
        }
    }
}

impl PartialEq for Expr {
    fn eq(&self, other: &Self) -> bool {
        self.kind == other.kind
    }
}

/// Scalar expression forms.
#[derive(Clone, Debug, PartialEq)]
pub enum ExprKind {
    /// A column reference. Identifier case is preserved.
    Column(String),
    /// An integer literal.
    Int(i64),
    /// A floating-point literal.
    Float(f64),
    /// A single-quoted string literal, with `''` escapes already decoded.
    String(String),
    /// `TRUE` or `FALSE`.
    Bool(bool),
    /// `NULL`.
    Null,
    /// Binary operation.
    Binary {
        /// Operator.
        op: BinaryOp,
        /// Left operand.
        left: Box<Expr>,
        /// Right operand.
        right: Box<Expr>,
    },
    /// Unary operation.
    Unary {
        /// Operator.
        op: UnaryOp,
        /// Operand.
        expr: Box<Expr>,
    },
    /// `CASE` expression. `operand` is `Some` for the simple form.
    Case {
        /// Optional subject of a simple `CASE`.
        operand: Option<Box<Expr>>,
        /// `(when, then)` branches in source order.
        branches: Vec<(Expr, Expr)>,
        /// Optional `ELSE`; absent means `NULL`.
        otherwise: Option<Box<Expr>>,
    },
    /// Scalar string function call.
    Function {
        /// Function called.
        function: StringFunction,
        /// Arguments in source order.
        args: Vec<Expr>,
    },
}

/// Argument to an aggregate call.
#[derive(Clone, Debug, PartialEq)]
pub enum AggregateArg {
    /// `*`, valid only for `count(*)`.
    All,
    /// A scalar expression.
    Expr(Expr),
}

/// One aggregate call in the select list.
#[derive(Clone, Debug, PartialEq)]
pub struct AggregateCall {
    /// Where the function name starts.
    pub location: Location,
    /// Aggregate function.
    pub function: AggregateFunc,
    /// Argument.
    pub argument: AggregateArg,
}

/// A select-list entry: either a scalar expression or an aggregate call.
#[derive(Clone, Debug, PartialEq)]
pub enum SelectExpr {
    /// A non-aggregate expression.
    Expr(Expr),
    /// An aggregate call.
    Aggregate(AggregateCall),
}

/// One item in the select list.
#[derive(Clone, Debug, PartialEq)]
pub struct SelectItem {
    /// Where the item starts.
    pub location: Location,
    /// Expression or aggregate.
    pub expr: SelectExpr,
    /// Optional `AS <alias>` name.
    pub alias: Option<String>,
}

impl SelectItem {
    /// True when the item is an aggregate.
    pub const fn is_aggregate(&self) -> bool {
        matches!(self.expr, SelectExpr::Aggregate(_))
    }
}

/// A `TUMBLE` group item.
#[derive(Clone, Debug, PartialEq)]
pub struct Tumble {
    /// Where `TUMBLE` starts.
    pub location: Location,
    /// Event-time expression supplying the timestamp.
    pub timestamp: Expr,
    /// Window size in milliseconds.
    pub size_ms: i64,
}

/// One `GROUP BY` item.
#[derive(Clone, Debug, PartialEq)]
pub enum GroupItem {
    /// A scalar grouping expression.
    Expr(Expr),
    /// A tumbling window specification.
    Tumble(Tumble),
}

impl GroupItem {
    /// Source location of the item.
    pub const fn location(&self) -> Location {
        match self {
            Self::Expr(expr) => expr.location,
            Self::Tumble(tumble) => tumble.location,
        }
    }
}

/// A parsed `CREATE STREAM` statement.
#[derive(Clone, Debug, PartialEq)]
pub struct CreateStream {
    /// Where `CREATE` starts.
    pub location: Location,
    /// Stream name, case preserved.
    pub name: String,
    /// Validated stream schema (duplicate columns are rejected while parsing).
    pub schema: crate::schema::Schema,
}

/// A parsed `CREATE VIEW` statement.
#[derive(Clone, Debug, PartialEq)]
pub struct CreateView {
    /// Where `CREATE` starts.
    pub location: Location,
    /// View name, case preserved.
    pub name: String,
    /// Select list in source order.
    pub select: Vec<SelectItem>,
    /// Source stream name, case preserved.
    pub from: String,
    /// Where the source stream name starts.
    pub from_location: Location,
    /// Optional `WHERE` predicate.
    pub filter: Option<Expr>,
    /// `GROUP BY` items in source order.
    pub group_by: Vec<GroupItem>,
}

impl CreateView {
    /// True when the select list contains at least one aggregate.
    pub fn has_aggregates(&self) -> bool {
        self.select.iter().any(SelectItem::is_aggregate)
    }
}

/// A parsed statement.
#[derive(Clone, Debug, PartialEq)]
pub enum Statement {
    /// `CREATE STREAM ...`.
    CreateStream(CreateStream),
    /// `CREATE VIEW ...`.
    CreateView(CreateView),
}

impl Statement {
    /// Source location of the statement.
    pub const fn location(&self) -> Location {
        match self {
            Self::CreateStream(statement) => statement.location,
            Self::CreateView(statement) => statement.location,
        }
    }
}
