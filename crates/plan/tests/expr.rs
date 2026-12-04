//! Scalar expression evaluation and its error cases.

use aggbalancer_plan::{Expr, PlanError, Row, StringFunction, Value};

fn row() -> Row {
    let mut row = Row::new();
    row.insert("i".into(), Value::Int(10));
    row.insert("j".into(), Value::Int(3));
    row.insert("f".into(), Value::Float(2.5));
    row.insert("s".into(), Value::Str("Hello, ÄÖ".into()));
    row.insert("n".into(), Value::Null);
    row.insert("b".into(), Value::Bool(true));
    row.insert("t".into(), Value::Timestamp(1_700_000_000_000));
    row
}

#[test]
fn arithmetic_and_numeric_promotion() {
    let row = row();
    assert_eq!(
        Expr::add(Expr::column("i"), Expr::column("j"))
            .eval(&row)
            .unwrap(),
        Value::Int(13)
    );
    assert_eq!(
        Expr::div(Expr::column("i"), Expr::column("j"))
            .eval(&row)
            .unwrap(),
        Value::Int(3)
    );
    assert_eq!(
        Expr::add(Expr::column("i"), Expr::column("f"))
            .eval(&row)
            .unwrap(),
        Value::Float(12.5)
    );
    assert_eq!(
        Expr::mul(Expr::column("i"), Expr::literal(Value::Null))
            .eval(&row)
            .unwrap(),
        Value::Null
    );
}

#[test]
fn arithmetic_errors_are_typed() {
    let row = row();
    assert_eq!(
        Expr::div(Expr::column("i"), Expr::literal(Value::Int(0))).eval(&row),
        Err(PlanError::DivisionByZero)
    );
    assert_eq!(
        Expr::div(Expr::column("i"), Expr::literal(Value::Float(0.0))).eval(&row),
        Err(PlanError::DivisionByZero)
    );
    assert!(matches!(
        Expr::add(Expr::column("i"), Expr::column("s")).eval(&row),
        Err(PlanError::TypeMismatch { .. })
    ));
    assert_eq!(
        Expr::add(
            Expr::literal(Value::Int(i64::MAX)),
            Expr::literal(Value::Int(1))
        )
        .eval(&row),
        Err(PlanError::ArithmeticOverflow)
    );
}

#[test]
fn comparisons_handle_numeric_promotion_and_types() {
    let row = row();
    assert_eq!(
        Expr::eq(Expr::column("i"), Expr::literal(Value::Float(10.0)))
            .eval(&row)
            .unwrap(),
        Value::Bool(true)
    );
    assert_eq!(
        Expr::lt(Expr::column("i"), Expr::column("f"))
            .eval(&row)
            .unwrap(),
        Value::Bool(false)
    );
    assert_eq!(
        Expr::eq(
            Expr::column("s"),
            Expr::literal(Value::Str("Hello, ÄÖ".into()))
        )
        .eval(&row)
        .unwrap(),
        Value::Bool(true)
    );
    assert_eq!(
        Expr::gt(
            Expr::column("t"),
            Expr::literal(Value::Timestamp(1_600_000_000_000))
        )
        .eval(&row)
        .unwrap(),
        Value::Bool(true)
    );
    assert_eq!(
        Expr::eq(Expr::column("n"), Expr::literal(Value::Null))
            .eval(&row)
            .unwrap(),
        Value::Null
    );
    assert!(matches!(
        Expr::eq(Expr::column("s"), Expr::column("i")).eval(&row),
        Err(PlanError::TypeMismatch { .. })
    ));
}

#[test]
fn boolean_logic_is_three_valued() {
    let row = row();
    let unknown = Expr::literal(Value::Null);
    let yes = Expr::literal(Value::Bool(true));
    let no = Expr::literal(Value::Bool(false));

    assert_eq!(
        Expr::and(yes.clone(), no.clone()).eval(&row).unwrap(),
        Value::Bool(false)
    );
    assert_eq!(
        Expr::and(unknown.clone(), no).eval(&row).unwrap(),
        Value::Bool(false)
    );
    assert_eq!(
        Expr::and(unknown.clone(), yes.clone()).eval(&row).unwrap(),
        Value::Null
    );
    assert_eq!(
        Expr::or(yes, unknown.clone()).eval(&row).unwrap(),
        Value::Bool(true)
    );
    assert_eq!(
        Expr::or(Expr::literal(Value::Bool(false)), unknown.clone())
            .eval(&row)
            .unwrap(),
        Value::Null
    );
    assert_eq!(Expr::not(unknown).eval(&row).unwrap(), Value::Null);
    assert!(matches!(
        Expr::and(Expr::column("i"), Expr::literal(Value::Bool(true))).eval(&row),
        Err(PlanError::TypeMismatch { .. })
    ));
}

#[test]
fn case_expressions_work_in_both_forms() {
    let row = row();
    let searched = Expr::case(
        vec![
            (
                Expr::gt(Expr::column("i"), Expr::literal(Value::Int(100))),
                Expr::literal(Value::Str("big".into())),
            ),
            (
                Expr::gt(Expr::column("i"), Expr::literal(Value::Int(5))),
                Expr::literal(Value::Str("medium".into())),
            ),
        ],
        Expr::literal(Value::Str("small".into())),
    );
    assert_eq!(searched.eval(&row).unwrap(), Value::Str("medium".into()));

    let simple = Expr::simple_case(
        Expr::column("s"),
        vec![(
            Expr::literal(Value::Str("nope".into())),
            Expr::literal(Value::Int(0)),
        )],
        Expr::literal(Value::Int(1)),
    );
    assert_eq!(simple.eval(&row).unwrap(), Value::Int(1));

    let null_subject = Expr::simple_case(
        Expr::column("n"),
        vec![(Expr::literal(Value::Null), Expr::literal(Value::Int(0)))],
        Expr::literal(Value::Int(1)),
    );
    assert_eq!(null_subject.eval(&row).unwrap(), Value::Int(1));

    assert!(matches!(
        Expr::case(
            vec![(Expr::column("i"), Expr::literal(Value::Int(1)))],
            Expr::literal(Value::Int(0))
        )
        .eval(&row),
        Err(PlanError::TypeMismatch { .. })
    ));
}

#[test]
fn string_functions_and_null_propagation() {
    let row = row();
    assert_eq!(
        Expr::lower(Expr::column("s")).eval(&row).unwrap(),
        Value::Str("hello, äö".into())
    );
    assert_eq!(
        Expr::upper(Expr::column("s")).eval(&row).unwrap(),
        Value::Str("HELLO, ÄÖ".into())
    );
    assert_eq!(
        Expr::length(Expr::column("s")).eval(&row).unwrap(),
        Value::Int(9)
    );
    assert_eq!(
        Expr::concat(vec![
            Expr::literal(Value::Str("a".into())),
            Expr::literal(Value::Str("b".into())),
        ])
        .eval(&row)
        .unwrap(),
        Value::Str("ab".into())
    );
    assert_eq!(
        Expr::concat(vec![
            Expr::literal(Value::Str("a".into())),
            Expr::literal(Value::Null),
        ])
        .eval(&row)
        .unwrap(),
        Value::Null
    );
    assert_eq!(
        Expr::lower(Expr::column("n")).eval(&row).unwrap(),
        Value::Null
    );
    assert!(matches!(
        Expr::lower(Expr::column("i")).eval(&row),
        Err(PlanError::TypeMismatch { .. })
    ));
    assert!(matches!(
        Expr::concat(vec![Expr::literal(Value::Int(1))]).eval(&row),
        Err(PlanError::TypeMismatch { .. })
    ));
}

#[test]
fn unknown_columns_and_invalid_shapes_are_errors() {
    let row = row();
    assert_eq!(
        Expr::column("missing").eval(&row),
        Err(PlanError::UnknownColumn("missing".into()))
    );
    assert!(matches!(
        Expr::function(StringFunction::Lower, vec![]).eval(&row),
        Err(PlanError::InvalidPlan(_))
    ));
    assert!(matches!(
        Expr::function(
            StringFunction::Length,
            vec![
                Expr::literal(Value::Str("a".into())),
                Expr::literal(Value::Str("b".into())),
            ]
        )
        .eval(&row),
        Err(PlanError::InvalidPlan(_))
    ));
    assert!(Expr::column("").validate().is_err());
    assert!(Expr::concat(vec![]).validate().is_err());
    assert!(
        Expr::length(Expr::literal(Value::Str("a".into())))
            .validate()
            .is_ok()
    );
}

#[test]
fn evaluating_a_missing_column_has_no_side_effects_or_panics() {
    let row = row();
    let expression = Expr::case(
        vec![(Expr::column("missing"), Expr::literal(Value::Int(1)))],
        Expr::literal(Value::Int(2)),
    );
    assert!(expression.eval(&row).is_err());
    assert_eq!(row.get("missing"), None);
}
