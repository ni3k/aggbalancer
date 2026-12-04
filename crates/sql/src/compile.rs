//! Type checking and lowering from the SQL AST to `aggbalancer-plan`.

use std::collections::BTreeSet;

use aggbalancer_plan::{
    AggregateFunc, AggregateSpec, CompiledPlan, Expr as PlanExpr, GroupKey, Plan, StringFunction,
    Value, WindowSpec,
};

use crate::ast::{
    AggregateArg, AggregateCall, BinaryOp, CreateView, Expr, ExprKind, GroupItem, SelectExpr,
    SelectItem, UnaryOp,
};
use crate::error::SqlError;
use crate::location::Location;
use crate::schema::{Catalog, ColumnType, Schema};

/// Type inferred for a scalar expression. `Null` is the type of a bare `NULL`
/// literal and is compatible with every other type.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CheckType {
    Null,
    String,
    Int,
    Double,
    Bool,
    Timestamp,
}

impl CheckType {
    const fn from_column(ty: ColumnType) -> Self {
        match ty {
            ColumnType::String => Self::String,
            ColumnType::Int => Self::Int,
            ColumnType::Double => Self::Double,
            ColumnType::Bool => Self::Bool,
            ColumnType::Timestamp => Self::Timestamp,
        }
    }

    const fn name(self) -> &'static str {
        match self {
            Self::Null => "NULL",
            Self::String => "STRING",
            Self::Int => "INT",
            Self::Double => "DOUBLE",
            Self::Bool => "BOOL",
            Self::Timestamp => "TIMESTAMP",
        }
    }

    const fn is_numeric(self) -> bool {
        matches!(self, Self::Int | Self::Double)
    }
}

/// Compile a parsed `CREATE VIEW` against `catalog`.
///
/// Returns a validated [`CompiledPlan`]. All static checks happen here:
/// unknown streams and columns, aggregate input types, `WHERE` boolean-ness,
/// `TUMBLE` timestamp type, and select-list/group-key consistency.
pub fn compile_view(view: &CreateView, catalog: &Catalog) -> Result<CompiledPlan, SqlError> {
    let schema = catalog.get(&view.from).ok_or_else(|| {
        SqlError::new(
            format!("unknown stream '{}'", view.from),
            view.from_location,
        )
    })?;
    compile_view_with_schema(view, schema)
}

/// Compile a parsed `CREATE VIEW` against a single stream schema.
///
/// This is the same as [`compile_view`] without the catalog lookup; it is
/// useful when the caller already resolved the source stream.
pub fn compile_view_with_schema(
    view: &CreateView,
    schema: &Schema,
) -> Result<CompiledPlan, SqlError> {
    let mut window_size: Option<i64> = None;
    let mut group_sql = Vec::new();
    let mut group_keys = Vec::new();
    let mut used_outputs = BTreeSet::new();

    for item in &view.group_by {
        match item {
            GroupItem::Tumble(tumble) => {
                if window_size.is_some() {
                    return Err(SqlError::new(
                        "multiple TUMBLE windows are not supported in v0",
                        tumble.location,
                    ));
                }
                let (_, timestamp_type) = compile_expr(&tumble.timestamp, schema)?;
                if timestamp_type != CheckType::Timestamp {
                    return Err(SqlError::new(
                        format!(
                            "TUMBLE requires a TIMESTAMP expression, found {}",
                            timestamp_type.name()
                        ),
                        tumble.timestamp.location,
                    ));
                }
                window_size = Some(tumble.size_ms);
            }
            GroupItem::Expr(expr) => {
                let (planned, _) = compile_expr(expr, schema)?;
                let output = expression_output_name(expr);
                if !used_outputs.insert(output.clone()) {
                    return Err(SqlError::new(
                        format!("duplicate output name '{output}'"),
                        expr.location,
                    ));
                }
                group_keys.push(GroupKey::new(output, planned));
                group_sql.push(expr.clone());
            }
        }
    }

    let Some(window_size) = window_size else {
        if let Some(aggregate) = view.select.iter().find(|item| item.is_aggregate()) {
            return Err(SqlError::new(
                "aggregate functions require GROUP BY with a TUMBLE(...) window in v0",
                aggregate.location,
            ));
        }
        let location = view
            .group_by
            .first()
            .map_or(view.location, GroupItem::location);
        return Err(SqlError::new(
            "CREATE VIEW requires a TUMBLE(...) GROUP BY item in v0",
            location,
        ));
    };

    let filter = match &view.filter {
        Some(expr) => {
            let (planned, predicate_type) = compile_expr(expr, schema)?;
            if predicate_type != CheckType::Bool {
                return Err(SqlError::new(
                    format!(
                        "WHERE requires a BOOL expression, found {}",
                        predicate_type.name()
                    ),
                    expr.location,
                ));
            }
            Some(planned)
        }
        None => None,
    };

    let bare_group_columns: BTreeSet<String> = group_sql
        .iter()
        .filter_map(|expr| expr.as_column().map(str::to_owned))
        .collect();
    let mut selected_outputs = BTreeSet::new();
    let mut aggregates = Vec::new();

    for item in &view.select {
        match &item.expr {
            SelectExpr::Aggregate(call) => {
                let spec = compile_aggregate(call, item, schema)?;
                if !used_outputs.insert(spec.output.clone()) {
                    return Err(SqlError::new(
                        format!("duplicate output name '{}'", spec.output),
                        item.location,
                    ));
                }
                if !selected_outputs.insert(spec.output.clone()) {
                    return Err(SqlError::new(
                        format!("duplicate output name '{}'", spec.output),
                        item.location,
                    ));
                }
                aggregates.push(spec);
            }
            SelectExpr::Expr(expr) => {
                let (planned, _) = compile_expr(expr, schema)?;
                let output = item
                    .alias
                    .clone()
                    .unwrap_or_else(|| expression_output_name(expr));
                if !selected_outputs.insert(output.clone()) {
                    return Err(SqlError::new(
                        format!("duplicate output name '{output}'"),
                        item.location,
                    ));
                }

                if let Some(index) = group_sql.iter().position(|group| group == expr) {
                    let existing_output = group_keys[index].output.clone();
                    if existing_output != output {
                        if !used_outputs.insert(output.clone()) {
                            return Err(SqlError::new(
                                format!("duplicate output name '{output}'"),
                                item.location,
                            ));
                        }
                        let expression = group_keys[index].expr.clone();
                        group_keys.push(GroupKey::new(output, expression));
                    }
                } else if covered_by_group_keys(expr, &group_sql, &bare_group_columns) {
                    if !used_outputs.insert(output.clone()) {
                        return Err(SqlError::new(
                            format!("duplicate output name '{output}'"),
                            item.location,
                        ));
                    }
                    group_keys.push(GroupKey::new(output, planned));
                } else {
                    return Err(SqlError::new(
                        format!(
                            "select expression '{}' is neither a group key nor derived from group keys",
                            expression_output_name(expr)
                        ),
                        expr.location,
                    ));
                }
            }
        }
    }

    let mut builder = Plan::builder(view.from.clone())
        .window(WindowSpec::tumbling(window_size))
        .aggregate(group_keys, aggregates)
        .sink(view.name.clone());
    if let Some(filter) = filter {
        builder = builder.filter(filter);
    }
    builder
        .compile()
        .map_err(|error| SqlError::new(format!("invalid compiled plan: {error}"), view.location))
}

fn compile_aggregate(
    call: &AggregateCall,
    item: &SelectItem,
    schema: &Schema,
) -> Result<AggregateSpec, SqlError> {
    let output = item
        .alias
        .clone()
        .unwrap_or_else(|| aggregate_output_name(call));
    match &call.argument {
        AggregateArg::All => {
            if call.function != AggregateFunc::Count {
                return Err(SqlError::new(
                    format!("{} does not accept '*'", call.function.name()),
                    call.location,
                ));
            }
            Ok(AggregateSpec::count_all(output))
        }
        AggregateArg::Expr(expr) => {
            let (planned, argument_type) = compile_expr(expr, schema)?;
            if call.function != AggregateFunc::Count && !argument_type.is_numeric() {
                return Err(SqlError::new(
                    format!(
                        "{} requires a numeric argument, found {}",
                        call.function.name(),
                        argument_type.name()
                    ),
                    expr.location,
                ));
            }
            Ok(AggregateSpec::new(output, call.function, Some(planned)))
        }
    }
}

fn compile_expr(expr: &Expr, schema: &Schema) -> Result<(PlanExpr, CheckType), SqlError> {
    match &expr.kind {
        ExprKind::Column(name) => {
            let column = schema
                .column(name)
                .ok_or_else(|| SqlError::new(format!("unknown column '{name}'"), expr.location))?;
            Ok((
                PlanExpr::column(name.clone()),
                CheckType::from_column(column.ty),
            ))
        }
        ExprKind::Int(value) => Ok((PlanExpr::lit(Value::Int(*value)), CheckType::Int)),
        ExprKind::Float(value) => Ok((PlanExpr::lit(Value::Float(*value)), CheckType::Double)),
        ExprKind::String(value) => {
            Ok((PlanExpr::lit(Value::Str(value.clone())), CheckType::String))
        }
        ExprKind::Bool(value) => Ok((PlanExpr::lit(Value::Bool(*value)), CheckType::Bool)),
        ExprKind::Null => Ok((PlanExpr::lit(Value::Null), CheckType::Null)),
        ExprKind::Binary { op, left, right } => {
            let (left_plan, left_type) = compile_expr(left, schema)?;
            let (right_plan, right_type) = compile_expr(right, schema)?;
            match op {
                BinaryOp::And | BinaryOp::Or => {
                    require_boolean(left_type, left.location, op.as_str(), true)?;
                    require_boolean(right_type, right.location, op.as_str(), true)?;
                    let plan_op = if *op == BinaryOp::And {
                        aggbalancer_plan::BinaryOp::And
                    } else {
                        aggbalancer_plan::BinaryOp::Or
                    };
                    Ok((
                        PlanExpr::binary(plan_op, left_plan, right_plan),
                        CheckType::Bool,
                    ))
                }
                BinaryOp::Eq
                | BinaryOp::Ne
                | BinaryOp::Lt
                | BinaryOp::Le
                | BinaryOp::Gt
                | BinaryOp::Ge => {
                    if !comparable(left_type, right_type) {
                        return Err(SqlError::new(
                            format!(
                                "comparison requires compatible types, found {} and {}",
                                left_type.name(),
                                right_type.name()
                            ),
                            expr.location,
                        ));
                    }
                    let plan_op = plan_binary(*op).ok_or_else(|| {
                        SqlError::new(
                            format!("unsupported operator {}", op.as_str()),
                            expr.location,
                        )
                    })?;
                    Ok((
                        PlanExpr::binary(plan_op, left_plan, right_plan),
                        CheckType::Bool,
                    ))
                }
                BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mul | BinaryOp::Div | BinaryOp::Mod => {
                    let Some(result_type) = arithmetic_type(left_type, right_type) else {
                        return Err(SqlError::new(
                            format!(
                                "arithmetic requires numeric operands, found {} and {}",
                                left_type.name(),
                                right_type.name()
                            ),
                            expr.location,
                        ));
                    };
                    let planned = if *op == BinaryOp::Mod {
                        desugar_mod(left_plan, right_plan)
                    } else {
                        let plan_op = plan_binary(*op).ok_or_else(|| {
                            SqlError::new(
                                format!("unsupported operator {}", op.as_str()),
                                expr.location,
                            )
                        })?;
                        PlanExpr::binary(plan_op, left_plan, right_plan)
                    };
                    Ok((planned, result_type))
                }
            }
        }
        ExprKind::Unary { op, expr: operand } => {
            let (planned, operand_type) = compile_expr(operand, schema)?;
            match op {
                UnaryOp::Neg => {
                    if !operand_type.is_numeric() && operand_type != CheckType::Null {
                        return Err(SqlError::new(
                            format!(
                                "unary '-' requires a numeric operand, found {}",
                                operand_type.name()
                            ),
                            expr.location,
                        ));
                    }
                    // The plan expression language has no unary minus; `0 - x`
                    // has the same numeric behaviour (including overflow).
                    let negated = PlanExpr::sub(PlanExpr::lit(Value::Int(0)), planned);
                    Ok((negated, operand_type))
                }
                UnaryOp::Not => {
                    require_boolean(operand_type, operand.location, "NOT", true)?;
                    Ok((PlanExpr::not(planned), CheckType::Bool))
                }
            }
        }
        ExprKind::Case {
            operand,
            branches,
            otherwise,
        } => {
            let (operand_plan, operand_type) = match operand {
                Some(operand) => {
                    let (planned, ty) = compile_expr(operand, schema)?;
                    (Some(planned), Some(ty))
                }
                None => (None, None),
            };

            let mut branch_plans = Vec::with_capacity(branches.len());
            let mut result_type: Option<CheckType> = None;
            for (when, then) in branches {
                let (when_plan, when_type) = compile_expr(when, schema)?;
                let (then_plan, then_type) = compile_expr(then, schema)?;
                if let Some(operand_type) = operand_type {
                    if !comparable(operand_type, when_type) {
                        return Err(SqlError::new(
                            format!(
                                "CASE operand of type {} is not comparable with WHEN value of type {}",
                                operand_type.name(),
                                when_type.name()
                            ),
                            when.location,
                        ));
                    }
                } else {
                    require_boolean(when_type, when.location, "CASE WHEN", true)?;
                }
                result_type = Some(match result_type {
                    None => then_type,
                    Some(previous) => join_types(previous, then_type).ok_or_else(|| {
                        SqlError::new(
                            format!(
                                "CASE branches have incompatible types {} and {}",
                                previous.name(),
                                then_type.name()
                            ),
                            then.location,
                        )
                    })?,
                });
                branch_plans.push((when_plan, then_plan));
            }

            let (otherwise_plan, otherwise_type) = match otherwise {
                Some(otherwise) => {
                    let (planned, ty) = compile_expr(otherwise, schema)?;
                    (planned, ty)
                }
                None => (PlanExpr::lit(Value::Null), CheckType::Null),
            };
            let result_type = match result_type {
                None => otherwise_type,
                Some(previous) => join_types(previous, otherwise_type).ok_or_else(|| {
                    SqlError::new(
                        format!(
                            "CASE branches have incompatible types {} and {}",
                            previous.name(),
                            otherwise_type.name()
                        ),
                        otherwise
                            .as_ref()
                            .map_or(expr.location, |otherwise| otherwise.location),
                    )
                })?,
            };

            let planned = match operand_plan {
                Some(operand) => PlanExpr::simple_case(operand, branch_plans, otherwise_plan),
                None => PlanExpr::case(branch_plans, otherwise_plan),
            };
            Ok((planned, result_type))
        }
        ExprKind::Function { function, args } => {
            let mut planned_args = Vec::with_capacity(args.len());
            let mut argument_types = Vec::with_capacity(args.len());
            for arg in args {
                let (planned, ty) = compile_expr(arg, schema)?;
                planned_args.push(planned);
                argument_types.push((ty, arg.location));
            }
            compile_function(*function, planned_args, &argument_types, expr.location)
        }
    }
}

fn compile_function(
    function: StringFunction,
    planned_args: Vec<PlanExpr>,
    argument_types: &[(CheckType, Location)],
    location: Location,
) -> Result<(PlanExpr, CheckType), SqlError> {
    let arity = match function {
        StringFunction::Lower | StringFunction::Upper | StringFunction::Length => 1,
        StringFunction::Concat => {
            if argument_types.is_empty() {
                return Err(SqlError::new(
                    "concat requires at least one argument",
                    location,
                ));
            }
            argument_types.len()
        }
    };
    if argument_types.len() != arity {
        return Err(SqlError::new(
            format!(
                "{} expects {arity} argument(s), got {}",
                function.name(),
                argument_types.len()
            ),
            location,
        ));
    }
    for (ty, arg_location) in argument_types {
        if *ty != CheckType::String && *ty != CheckType::Null {
            return Err(SqlError::new(
                format!(
                    "{} expects a STRING argument, found {}",
                    function.name(),
                    ty.name()
                ),
                *arg_location,
            ));
        }
    }
    let result = match function {
        StringFunction::Length => CheckType::Int,
        StringFunction::Lower | StringFunction::Upper | StringFunction::Concat => CheckType::String,
    };
    Ok((PlanExpr::function(function, planned_args), result))
}

fn require_boolean(
    ty: CheckType,
    location: Location,
    construct: &str,
    allow_null: bool,
) -> Result<(), SqlError> {
    if ty == CheckType::Bool || (allow_null && ty == CheckType::Null) {
        Ok(())
    } else {
        Err(SqlError::new(
            format!(
                "{construct} requires a BOOL expression, found {}",
                ty.name()
            ),
            location,
        ))
    }
}

fn arithmetic_type(left: CheckType, right: CheckType) -> Option<CheckType> {
    match (left, right) {
        (CheckType::Null, CheckType::Null) => Some(CheckType::Null),
        (CheckType::Null, other) | (other, CheckType::Null) if other.is_numeric() => Some(other),
        (CheckType::Int, CheckType::Int) => Some(CheckType::Int),
        (CheckType::Double, CheckType::Double) => Some(CheckType::Double),
        (CheckType::Int, CheckType::Double) | (CheckType::Double, CheckType::Int) => {
            Some(CheckType::Double)
        }
        _ => None,
    }
}

fn comparable(left: CheckType, right: CheckType) -> bool {
    left == CheckType::Null
        || right == CheckType::Null
        || left == right
        || (left.is_numeric() && right.is_numeric())
}

fn join_types(left: CheckType, right: CheckType) -> Option<CheckType> {
    match (left, right) {
        (CheckType::Null, other) | (other, CheckType::Null) => Some(other),
        (CheckType::Int, CheckType::Int) => Some(CheckType::Int),
        (CheckType::Double, CheckType::Double) => Some(CheckType::Double),
        (CheckType::Int, CheckType::Double) | (CheckType::Double, CheckType::Int) => {
            Some(CheckType::Double)
        }
        (left, right) if left == right => Some(left),
        _ => None,
    }
}

fn plan_binary(op: BinaryOp) -> Option<aggbalancer_plan::BinaryOp> {
    use aggbalancer_plan::BinaryOp as PlanOp;
    match op {
        BinaryOp::Add => Some(PlanOp::Add),
        BinaryOp::Sub => Some(PlanOp::Sub),
        BinaryOp::Mul => Some(PlanOp::Mul),
        BinaryOp::Div => Some(PlanOp::Div),
        BinaryOp::Eq => Some(PlanOp::Eq),
        BinaryOp::Ne => Some(PlanOp::Ne),
        BinaryOp::Lt => Some(PlanOp::Lt),
        BinaryOp::Le => Some(PlanOp::Le),
        BinaryOp::Gt => Some(PlanOp::Gt),
        BinaryOp::Ge => Some(PlanOp::Ge),
        BinaryOp::And => Some(PlanOp::And),
        BinaryOp::Or => Some(PlanOp::Or),
        BinaryOp::Mod => None,
    }
}

/// The plan expression language has no remainder operator. `a % b` is lowered
/// to `a - (a / b) * b`, which matches truncating integer remainder and keeps
/// the same division-by-zero error behaviour. Transforms are pure, so the
/// repeated operand evaluation is unobservable.
fn desugar_mod(left: PlanExpr, right: PlanExpr) -> PlanExpr {
    let quotient = PlanExpr::div(left.clone(), right.clone());
    let product = PlanExpr::mul(quotient, right);
    PlanExpr::sub(left, product)
}

fn covered_by_group_keys(
    expr: &Expr,
    group_sql: &[Expr],
    bare_group_columns: &BTreeSet<String>,
) -> bool {
    if group_sql.iter().any(|group| group == expr) {
        return true;
    }
    match &expr.kind {
        ExprKind::Column(name) => bare_group_columns.contains(name),
        ExprKind::Int(_)
        | ExprKind::Float(_)
        | ExprKind::String(_)
        | ExprKind::Bool(_)
        | ExprKind::Null => true,
        ExprKind::Binary { left, right, .. } => {
            covered_by_group_keys(left, group_sql, bare_group_columns)
                && covered_by_group_keys(right, group_sql, bare_group_columns)
        }
        ExprKind::Unary { expr, .. } => covered_by_group_keys(expr, group_sql, bare_group_columns),
        ExprKind::Case {
            operand,
            branches,
            otherwise,
        } => {
            operand
                .as_deref()
                .is_none_or(|operand| covered_by_group_keys(operand, group_sql, bare_group_columns))
                && branches.iter().all(|(when, then)| {
                    covered_by_group_keys(when, group_sql, bare_group_columns)
                        && covered_by_group_keys(then, group_sql, bare_group_columns)
                })
                && otherwise.as_deref().is_none_or(|otherwise| {
                    covered_by_group_keys(otherwise, group_sql, bare_group_columns)
                })
        }
        ExprKind::Function { args, .. } => args
            .iter()
            .all(|arg| covered_by_group_keys(arg, group_sql, bare_group_columns)),
    }
}

/// Default output name for a non-aggregate expression when no alias is given.
pub fn expression_output_name(expr: &Expr) -> String {
    match &expr.kind {
        ExprKind::Column(name) => name.clone(),
        ExprKind::Int(value) => value.to_string(),
        ExprKind::Float(value) => value.to_string(),
        ExprKind::String(value) => format!("'{value}'"),
        ExprKind::Bool(value) => value.to_string(),
        ExprKind::Null => "null".to_owned(),
        ExprKind::Binary { op, left, right } => format!(
            "{} {} {}",
            expression_output_name(left),
            op.as_str(),
            expression_output_name(right)
        ),
        ExprKind::Unary { op, expr } => {
            format!("{} {}", op.as_str(), expression_output_name(expr))
        }
        ExprKind::Case { .. } => "case".to_owned(),
        ExprKind::Function { function, args } => {
            let args: Vec<String> = args.iter().map(expression_output_name).collect();
            format!("{}({})", function.name(), args.join(", "))
        }
    }
}

/// Default output name for an aggregate when no alias is given.
pub fn aggregate_output_name(call: &AggregateCall) -> String {
    match &call.argument {
        AggregateArg::All => "count".to_owned(),
        AggregateArg::Expr(expr) => {
            format!("{}({})", call.function.name(), expression_output_name(expr))
        }
    }
}
