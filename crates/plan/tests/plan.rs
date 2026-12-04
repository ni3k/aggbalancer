//! Plan shape validation.

use aggbalancer_plan::{
    Aggregate, AggregateFunc, AggregateSpec, Expr, GroupKey, NamedExpr, Plan, PlanError, Value,
    WindowSpec, compile_plan,
};

fn count_specs() -> Vec<AggregateSpec> {
    vec![AggregateSpec::count_all("n")]
}

fn plan_with_window_and_aggregate() -> Plan {
    Plan::builder("events")
        .window(WindowSpec::tumbling(1000))
        .aggregate(
            vec![GroupKey::new("route", Expr::column("route"))],
            count_specs(),
        )
        .sink("view")
        .build()
        .expect("valid")
}

fn assert_invalid(plan: Plan, needle: &str) {
    match plan.validate() {
        Err(PlanError::InvalidPlan(message)) => assert!(
            message.contains(needle),
            "expected {needle:?} in {message:?}"
        ),
        other => panic!("expected invalid plan, got {other:?}"),
    }
}

#[test]
fn valid_plan_compiles() {
    let plan = plan_with_window_and_aggregate();
    let compiled = plan.clone().compile().unwrap();
    assert_eq!(compiled.source_stream(), "events");
    assert_eq!(compiled.view(), "view");
    assert_eq!(compiled.window().map(WindowSpec::size_ms), Some(1000));
    assert!(compiled.is_aggregate());
    assert_eq!(compiled.allowed_lateness_ms(), 0);
    assert!(compile_plan(plan).is_ok());
}

#[test]
fn aggregate_without_window_is_rejected() {
    let plan = Plan::builder("events")
        .aggregate(Vec::new(), count_specs())
        .sink("view")
        .build();
    assert!(matches!(plan, Err(PlanError::InvalidPlan(_))));
    let plan = Plan::builder("events")
        .aggregate(Vec::new(), count_specs())
        .sink("view")
        .plan()
        .clone();
    assert_invalid(plan, "aggregate requires a window");
}

#[test]
fn window_without_aggregate_is_rejected() {
    let plan = Plan::builder("events")
        .window(WindowSpec::tumbling(1000))
        .sink("view")
        .build();
    assert!(matches!(plan, Err(PlanError::InvalidPlan(_))));
    let plan = Plan::builder("events")
        .window(WindowSpec::tumbling(1000))
        .sink("view")
        .plan()
        .clone();
    assert_invalid(plan, "window requires an aggregate");
}

#[test]
fn duplicate_transform_names_are_rejected() {
    let plan = Plan::builder("events")
        .transform(vec![
            NamedExpr::new("x", Expr::literal(Value::Int(1))),
            NamedExpr::new("x", Expr::literal(Value::Int(2))),
        ])
        .sink("view")
        .plan()
        .clone();
    assert_invalid(plan, "duplicate transform output name");
}

#[test]
fn duplicate_result_names_are_rejected() {
    let plan = Plan::builder("events")
        .window(WindowSpec::tumbling(1000))
        .aggregate(
            vec![GroupKey::new("route", Expr::column("route"))],
            vec![
                AggregateSpec::count_all("route"),
                AggregateSpec::count_all("n"),
            ],
        )
        .sink("view")
        .plan()
        .clone();
    assert_invalid(plan, "duplicate output name");

    let plan = Plan::builder("events")
        .window(WindowSpec::tumbling(1000))
        .aggregate(
            vec![
                GroupKey::new("route", Expr::column("route")),
                GroupKey::new("route", Expr::column("route")),
            ],
            count_specs(),
        )
        .sink("view")
        .plan()
        .clone();
    assert_invalid(plan, "duplicate output name");

    let plan = Plan::builder("events")
        .window(WindowSpec::tumbling(1000))
        .aggregate(
            Vec::new(),
            vec![AggregateSpec::count_all("n"), AggregateSpec::count_all("n")],
        )
        .sink("view")
        .plan()
        .clone();
    assert_invalid(plan, "duplicate output name");
}

#[test]
fn window_size_must_be_positive() {
    for size in [0, -1] {
        let plan = Plan::builder("events")
            .window(WindowSpec::tumbling(size))
            .aggregate(Vec::new(), count_specs())
            .sink("view")
            .plan()
            .clone();
        assert_invalid(plan, "window size");
    }
}

#[test]
fn lateness_must_be_non_negative() {
    let plan = Plan::builder("events")
        .allowed_lateness_ms(-1)
        .sink("view")
        .plan()
        .clone();
    assert_invalid(plan, "allowed lateness");
}

#[test]
fn source_and_sink_must_not_be_empty() {
    assert_invalid(Plan::new("", "view"), "source stream");
    assert_invalid(Plan::new("events", ""), "sink view");
}

#[test]
fn aggregate_functions_require_inputs() {
    for function in [
        AggregateFunc::Sum,
        AggregateFunc::Min,
        AggregateFunc::Max,
        AggregateFunc::Avg,
    ] {
        let plan = Plan::builder("events")
            .window(WindowSpec::tumbling(1000))
            .aggregate(Vec::new(), vec![AggregateSpec::new("out", function, None)])
            .sink("view")
            .plan()
            .clone();
        assert_invalid(plan, "requires an input expression");
    }

    // count(*) without an input is legal.
    let plan = Plan::builder("events")
        .window(WindowSpec::tumbling(1000))
        .aggregate(
            Vec::new(),
            vec![AggregateSpec::new("n", AggregateFunc::Count, None)],
        )
        .sink("view")
        .build()
        .unwrap();
    assert!(plan.compile().is_ok());
}

#[test]
fn invalid_expression_shapes_are_rejected_by_plan_validation() {
    let plan = Plan::builder("events").filter(Expr::length(Expr::column("route")));
    // A valid arity is accepted structurally.
    assert!(plan.clone().sink("view").build().is_ok());

    let plan = Plan::builder("events")
        .filter(Expr::concat(Vec::new()))
        .sink("view")
        .plan()
        .clone();
    assert_invalid(plan, "concat requires");

    let plan = Plan::builder("events")
        .filter(Expr::column(""))
        .sink("view")
        .plan()
        .clone();
    assert_invalid(plan, "column reference");
}

#[test]
fn aggregate_builder_helpers_and_empty_group_keys() {
    let plan = Plan::builder("events")
        .tumbling(500)
        .aggregate(
            Vec::new(),
            vec![
                AggregateSpec::count_all("n"),
                AggregateSpec::count("non_null", Expr::column("value")),
                AggregateSpec::sum("total", Expr::column("value")),
                AggregateSpec::min("lo", Expr::column("value")),
                AggregateSpec::max("hi", Expr::column("value")),
                AggregateSpec::avg("mean", Expr::column("value")),
            ],
        )
        .sink("view")
        .build()
        .unwrap();
    assert!(plan.compile().is_ok());
    assert_eq!(
        Aggregate::new(Vec::new(), count_specs()).aggregates.len(),
        1
    );
}
