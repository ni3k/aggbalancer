//! Pure scalar expressions.
//!
//! Evaluation has no I/O, time source or randomness: the same row and
//! expression always produce the same value. Unknown columns, type mismatches
//! and division by zero are typed errors.
//!
//! Null behaviour follows SQL's three-valued logic:
//!
//! - arithmetic and comparisons involving `NULL` produce `NULL`;
//! - `NOT NULL` is `NULL`;
//! - `false AND anything` is `false`, `true OR anything` is `true`, and all
//!   other boolean combinations with `NULL` are `NULL`;
//! - `CASE` treats a `NULL` condition as not matching;
//! - `lower`, `upper`, `length` and `concat` propagate `NULL`.

use std::cmp::Ordering;
use std::collections::BTreeMap;

use crate::error::{PlanError, Result};
use crate::value::{Value, numeric_cmp};

/// A row: column name to value.
///
/// `BTreeMap` keeps iteration and snapshot output deterministic.
pub type Row = BTreeMap<String, Value>;

/// Binary operators supported by the scalar expression language.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum BinaryOp {
    /// Numeric addition.
    Add,
    /// Numeric subtraction.
    Sub,
    /// Numeric multiplication.
    Mul,
    /// Numeric division. Integer division truncates toward zero.
    Div,
    /// Equality.
    Eq,
    /// Inequality.
    Ne,
    /// Less than.
    Lt,
    /// Less than or equal.
    Le,
    /// Greater than.
    Gt,
    /// Greater than or equal.
    Ge,
    /// Three-valued boolean and.
    And,
    /// Three-valued boolean or.
    Or,
}

impl BinaryOp {
    /// Human-readable operator symbol.
    pub const fn symbol(self) -> &'static str {
        match self {
            Self::Add => "+",
            Self::Sub => "-",
            Self::Mul => "*",
            Self::Div => "/",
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

    const fn is_arithmetic(self) -> bool {
        matches!(self, Self::Add | Self::Sub | Self::Mul | Self::Div)
    }

    const fn is_comparison(self) -> bool {
        matches!(
            self,
            Self::Eq | Self::Ne | Self::Lt | Self::Le | Self::Gt | Self::Ge
        )
    }
}

/// String functions supported by the scalar expression language.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum StringFunction {
    /// Unicode lowercase.
    Lower,
    /// Unicode uppercase.
    Upper,
    /// Number of Unicode scalar values.
    Length,
    /// Concatenate one or more strings.
    Concat,
}

impl StringFunction {
    /// Stable function name.
    pub const fn name(self) -> &'static str {
        match self {
            Self::Lower => "lower",
            Self::Upper => "upper",
            Self::Length => "length",
            Self::Concat => "concat",
        }
    }
}

/// Scalar expression AST.
#[derive(Clone, Debug, PartialEq)]
pub enum Expr {
    /// Reference a column in the current row.
    Column(String),
    /// A constant.
    Literal(Value),
    /// Binary operation.
    Binary {
        /// Operator.
        op: BinaryOp,
        /// Left operand.
        left: Box<Expr>,
        /// Right operand.
        right: Box<Expr>,
    },
    /// Boolean negation.
    Not(Box<Expr>),
    /// `CASE` expression. `operand` is `Some` for the simple form and `None`
    /// for the searched form.
    Case {
        /// Optional subject of a simple `CASE`.
        operand: Option<Box<Expr>>,
        /// `(when, then)` branches, evaluated in order.
        branches: Vec<(Expr, Expr)>,
        /// `ELSE` result.
        otherwise: Box<Expr>,
    },
    /// Scalar function call.
    Function {
        /// Function to call.
        function: StringFunction,
        /// Arguments.
        args: Vec<Expr>,
    },
}

#[allow(clippy::should_implement_trait)]
impl Expr {
    /// Reference a column.
    pub fn column(name: impl Into<String>) -> Self {
        Self::Column(name.into())
    }

    /// A literal value.
    pub const fn literal(value: Value) -> Self {
        Self::Literal(value)
    }

    /// Shorthand for [`Expr::literal`].
    pub const fn lit(value: Value) -> Self {
        Self::Literal(value)
    }

    /// A binary expression.
    pub fn binary(op: BinaryOp, left: Expr, right: Expr) -> Self {
        Self::Binary {
            op,
            left: Box::new(left),
            right: Box::new(right),
        }
    }

    /// `left + right`.
    pub fn add(left: Expr, right: Expr) -> Self {
        Self::binary(BinaryOp::Add, left, right)
    }

    /// `left - right`.
    pub fn sub(left: Expr, right: Expr) -> Self {
        Self::binary(BinaryOp::Sub, left, right)
    }

    /// `left * right`.
    pub fn mul(left: Expr, right: Expr) -> Self {
        Self::binary(BinaryOp::Mul, left, right)
    }

    /// `left / right`.
    pub fn div(left: Expr, right: Expr) -> Self {
        Self::binary(BinaryOp::Div, left, right)
    }

    /// `left = right`.
    pub fn eq(left: Expr, right: Expr) -> Self {
        Self::binary(BinaryOp::Eq, left, right)
    }

    /// `left <> right`.
    pub fn ne(left: Expr, right: Expr) -> Self {
        Self::binary(BinaryOp::Ne, left, right)
    }

    /// `left < right`.
    pub fn lt(left: Expr, right: Expr) -> Self {
        Self::binary(BinaryOp::Lt, left, right)
    }

    /// `left <= right`.
    pub fn le(left: Expr, right: Expr) -> Self {
        Self::binary(BinaryOp::Le, left, right)
    }

    /// `left > right`.
    pub fn gt(left: Expr, right: Expr) -> Self {
        Self::binary(BinaryOp::Gt, left, right)
    }

    /// `left >= right`.
    pub fn ge(left: Expr, right: Expr) -> Self {
        Self::binary(BinaryOp::Ge, left, right)
    }

    /// `left AND right`.
    pub fn and(left: Expr, right: Expr) -> Self {
        Self::binary(BinaryOp::And, left, right)
    }

    /// `left OR right`.
    pub fn or(left: Expr, right: Expr) -> Self {
        Self::binary(BinaryOp::Or, left, right)
    }

    /// `NOT expr`.
    pub fn not(expr: Expr) -> Self {
        Self::Not(Box::new(expr))
    }

    /// Searched `CASE WHEN ... THEN ... ELSE ... END`.
    pub fn case(branches: Vec<(Expr, Expr)>, otherwise: Expr) -> Self {
        Self::Case {
            operand: None,
            branches,
            otherwise: Box::new(otherwise),
        }
    }

    /// Simple `CASE operand WHEN ... THEN ... ELSE ... END`.
    pub fn simple_case(operand: Expr, branches: Vec<(Expr, Expr)>, otherwise: Expr) -> Self {
        Self::Case {
            operand: Some(Box::new(operand)),
            branches,
            otherwise: Box::new(otherwise),
        }
    }

    /// A function call.
    pub fn function(function: StringFunction, args: Vec<Expr>) -> Self {
        Self::Function { function, args }
    }

    /// `lower(expr)`.
    pub fn lower(expr: Expr) -> Self {
        Self::function(StringFunction::Lower, vec![expr])
    }

    /// `upper(expr)`.
    pub fn upper(expr: Expr) -> Self {
        Self::function(StringFunction::Upper, vec![expr])
    }

    /// `length(expr)`.
    pub fn length(expr: Expr) -> Self {
        Self::function(StringFunction::Length, vec![expr])
    }

    /// `concat(args...)`.
    pub fn concat(args: Vec<Expr>) -> Self {
        Self::function(StringFunction::Concat, args)
    }

    /// Statically check function arities and column names.
    ///
    /// Column *existence* can only be checked against a row at evaluation time.
    pub fn validate(&self) -> Result<()> {
        match self {
            Self::Column(name) => {
                if name.is_empty() {
                    Err(PlanError::InvalidPlan(
                        "column reference must not be empty".to_owned(),
                    ))
                } else {
                    Ok(())
                }
            }
            Self::Literal(_) => Ok(()),
            Self::Binary { left, right, .. } => {
                left.validate()?;
                right.validate()
            }
            Self::Not(expr) => expr.validate(),
            Self::Case {
                operand,
                branches,
                otherwise,
            } => {
                if let Some(operand) = operand {
                    operand.validate()?;
                }
                for (when, then) in branches {
                    when.validate()?;
                    then.validate()?;
                }
                otherwise.validate()
            }
            Self::Function { function, args } => {
                let expected = match function {
                    StringFunction::Lower | StringFunction::Upper | StringFunction::Length => 1,
                    StringFunction::Concat => {
                        if args.is_empty() {
                            return Err(PlanError::InvalidPlan(
                                "concat requires at least one argument".to_owned(),
                            ));
                        }
                        args.len()
                    }
                };
                if args.len() != expected {
                    return Err(PlanError::InvalidPlan(format!(
                        "{} expects {expected} argument(s), got {}",
                        function.name(),
                        args.len()
                    )));
                }
                for arg in args {
                    arg.validate()?;
                }
                Ok(())
            }
        }
    }

    /// Evaluate the expression against a row.
    pub fn eval(&self, row: &Row) -> Result<Value> {
        match self {
            Self::Column(name) => row
                .get(name)
                .cloned()
                .ok_or_else(|| PlanError::UnknownColumn(name.clone())),
            Self::Literal(value) => Ok(value.clone()),
            Self::Binary { op, left, right } => {
                if *op == BinaryOp::And || *op == BinaryOp::Or {
                    return eval_boolean_binary(*op, left, right, row);
                }
                let left = left.eval(row)?;
                let right = right.eval(row)?;
                if op.is_arithmetic() {
                    eval_arithmetic(*op, left, right)
                } else if op.is_comparison() {
                    eval_comparison(*op, left, right)
                } else {
                    Err(PlanError::InvalidPlan(format!(
                        "unsupported operator {}",
                        op.symbol()
                    )))
                }
            }
            Self::Not(expr) => match boolean_value(expr.eval(row)?)? {
                Some(value) => Ok(Value::Bool(!value)),
                None => Ok(Value::Null),
            },
            Self::Case {
                operand,
                branches,
                otherwise,
            } => eval_case(operand.as_deref(), branches, otherwise, row),
            Self::Function { function, args } => eval_function(*function, args, row),
        }
    }
}

fn eval_boolean_binary(op: BinaryOp, left: &Expr, right: &Expr, row: &Row) -> Result<Value> {
    let left = boolean_value(left.eval(row)?)?;
    let right = boolean_value(right.eval(row)?)?;
    match op {
        BinaryOp::And => Ok(match (left, right) {
            (Some(false), _) | (_, Some(false)) => Value::Bool(false),
            (Some(true), Some(true)) => Value::Bool(true),
            _ => Value::Null,
        }),
        BinaryOp::Or => Ok(match (left, right) {
            (Some(true), _) | (_, Some(true)) => Value::Bool(true),
            (Some(false), Some(false)) => Value::Bool(false),
            _ => Value::Null,
        }),
        _ => Err(PlanError::InvalidPlan(format!(
            "{} is not a boolean operator",
            op.symbol()
        ))),
    }
}

fn boolean_value(value: Value) -> Result<Option<bool>> {
    match value {
        Value::Bool(value) => Ok(Some(value)),
        Value::Null => Ok(None),
        other => Err(PlanError::TypeMismatch {
            expected: "bool".to_owned(),
            actual: other.type_name().to_owned(),
        }),
    }
}

fn eval_arithmetic(op: BinaryOp, left: Value, right: Value) -> Result<Value> {
    if left.is_null() || right.is_null() {
        return Ok(Value::Null);
    }
    match (left, right) {
        (Value::Int(left), Value::Int(right)) => int_arithmetic(op, left, right),
        (Value::Int(left), Value::Float(right)) => float_arithmetic(op, left as f64, right),
        (Value::Float(left), Value::Int(right)) => float_arithmetic(op, left, right as f64),
        (Value::Float(left), Value::Float(right)) => float_arithmetic(op, left, right),
        (left, right) => Err(PlanError::TypeMismatch {
            expected: "numeric values".to_owned(),
            actual: format!("{} and {}", left.type_name(), right.type_name()),
        }),
    }
}

fn int_arithmetic(op: BinaryOp, left: i64, right: i64) -> Result<Value> {
    let result = match op {
        BinaryOp::Add => left.checked_add(right),
        BinaryOp::Sub => left.checked_sub(right),
        BinaryOp::Mul => left.checked_mul(right),
        BinaryOp::Div => {
            if right == 0 {
                return Err(PlanError::DivisionByZero);
            }
            left.checked_div(right)
        }
        _ => None,
    };
    result.map(Value::Int).ok_or(PlanError::ArithmeticOverflow)
}

fn float_arithmetic(op: BinaryOp, left: f64, right: f64) -> Result<Value> {
    let result = match op {
        BinaryOp::Add => left + right,
        BinaryOp::Sub => left - right,
        BinaryOp::Mul => left * right,
        BinaryOp::Div => {
            if right == 0.0 {
                return Err(PlanError::DivisionByZero);
            }
            left / right
        }
        _ => {
            return Err(PlanError::InvalidPlan(format!(
                "{} is not arithmetic",
                op.symbol()
            )));
        }
    };
    Ok(Value::Float(result))
}

fn eval_comparison(op: BinaryOp, left: Value, right: Value) -> Result<Value> {
    if left.is_null() || right.is_null() {
        return Ok(Value::Null);
    }
    if op == BinaryOp::Eq || op == BinaryOp::Ne {
        let equal = values_equal(&left, &right)?;
        return Ok(Value::Bool(if op == BinaryOp::Eq { equal } else { !equal }));
    }
    let ordering = values_order(&left, &right)?;
    let result = match op {
        BinaryOp::Lt => ordering == Ordering::Less,
        BinaryOp::Le => ordering != Ordering::Greater,
        BinaryOp::Gt => ordering == Ordering::Greater,
        BinaryOp::Ge => ordering != Ordering::Less,
        _ => {
            return Err(PlanError::InvalidPlan(format!(
                "{} is not a comparison",
                op.symbol()
            )));
        }
    };
    Ok(Value::Bool(result))
}

fn values_equal(left: &Value, right: &Value) -> Result<bool> {
    if let Some(ordering) = numeric_cmp(left, right) {
        return Ok(ordering == Ordering::Equal);
    }
    match (left, right) {
        (Value::Bool(left), Value::Bool(right)) => Ok(left == right),
        (Value::Str(left), Value::Str(right)) => Ok(left == right),
        (Value::Timestamp(left), Value::Timestamp(right)) => Ok(left == right),
        _ => Err(PlanError::TypeMismatch {
            expected: "two comparable values of the same type".to_owned(),
            actual: format!("{} and {}", left.type_name(), right.type_name()),
        }),
    }
}

fn values_order(left: &Value, right: &Value) -> Result<Ordering> {
    if let Some(ordering) = numeric_cmp(left, right) {
        return Ok(ordering);
    }
    match (left, right) {
        (Value::Bool(left), Value::Bool(right)) => Ok(left.cmp(right)),
        (Value::Str(left), Value::Str(right)) => Ok(left.cmp(right)),
        (Value::Timestamp(left), Value::Timestamp(right)) => Ok(left.cmp(right)),
        _ => Err(PlanError::TypeMismatch {
            expected: "two ordered values of the same type".to_owned(),
            actual: format!("{} and {}", left.type_name(), right.type_name()),
        }),
    }
}

fn eval_case(
    operand: Option<&Expr>,
    branches: &[(Expr, Expr)],
    otherwise: &Expr,
    row: &Row,
) -> Result<Value> {
    match operand {
        None => {
            for (when, then) in branches {
                if let Some(true) = boolean_value(when.eval(row)?)? {
                    return then.eval(row);
                }
            }
            otherwise.eval(row)
        }
        Some(operand) => {
            let subject = operand.eval(row)?;
            if subject.is_null() {
                return otherwise.eval(row);
            }
            for (when, then) in branches {
                let candidate = when.eval(row)?;
                if !candidate.is_null() && values_equal(&subject, &candidate)? {
                    return then.eval(row);
                }
            }
            otherwise.eval(row)
        }
    }
}

fn eval_function(function: StringFunction, args: &[Expr], row: &Row) -> Result<Value> {
    function.validate_arity(args.len())?;
    match function {
        StringFunction::Lower | StringFunction::Upper | StringFunction::Length => {
            let value = args[0].eval(row)?;
            match value {
                Value::Null => Ok(Value::Null),
                Value::Str(text) => match function {
                    StringFunction::Lower => Ok(Value::Str(text.to_lowercase())),
                    StringFunction::Upper => Ok(Value::Str(text.to_uppercase())),
                    StringFunction::Length => {
                        let length = i64::try_from(text.chars().count()).unwrap_or(i64::MAX);
                        Ok(Value::Int(length))
                    }
                    StringFunction::Concat => Err(PlanError::InvalidPlan(
                        "concat is handled separately".to_owned(),
                    )),
                },
                other => Err(PlanError::TypeMismatch {
                    expected: "string".to_owned(),
                    actual: other.type_name().to_owned(),
                }),
            }
        }
        StringFunction::Concat => {
            let mut output = String::new();
            let mut saw_null = false;
            for arg in args {
                match arg.eval(row)? {
                    Value::Null => saw_null = true,
                    Value::Str(text) => {
                        if !saw_null {
                            output.push_str(&text);
                        }
                    }
                    other => {
                        return Err(PlanError::TypeMismatch {
                            expected: "string".to_owned(),
                            actual: other.type_name().to_owned(),
                        });
                    }
                }
            }
            if saw_null {
                Ok(Value::Null)
            } else {
                Ok(Value::Str(output))
            }
        }
    }
}

impl StringFunction {
    fn validate_arity(self, actual: usize) -> Result<()> {
        let valid = match self {
            Self::Lower | Self::Upper | Self::Length => actual == 1,
            Self::Concat => actual >= 1,
        };
        if valid {
            Ok(())
        } else {
            Err(PlanError::InvalidPlan(format!(
                "{} received {actual} argument(s)",
                self.name()
            )))
        }
    }
}
