//! Public-API tests for parsing and compiling the v0 SQL subset.

use aggbalancer_plan::{AggregateFunc, BinaryOp as PlanBinaryOp, Expr as PlanExpr, Value};
use aggbalancer_sql::{
    BinaryOp, Catalog, ColumnType, Expr, ExprKind, GroupItem, Location, SelectExpr, Statement,
    StringFunction, compile_view, parse,
};

fn column(name: &str) -> Expr {
    Expr::new(Location::origin(), ExprKind::Column(name.to_owned()))
}

fn integer(value: i64) -> Expr {
    Expr::new(Location::origin(), ExprKind::Int(value))
}

fn float(value: f64) -> Expr {
    Expr::new(Location::origin(), ExprKind::Float(value))
}

fn string(value: &str) -> Expr {
    Expr::new(Location::origin(), ExprKind::String(value.to_owned()))
}

fn binary(op: BinaryOp, left: Expr, right: Expr) -> Expr {
    Expr::new(
        Location::origin(),
        ExprKind::Binary {
            op,
            left: Box::new(left),
            right: Box::new(right),
        },
    )
}

fn unary_not(expr: Expr) -> Expr {
    Expr::new(
        Location::origin(),
        ExprKind::Unary {
            op: aggbalancer_sql::UnaryOp::Not,
            expr: Box::new(expr),
        },
    )
}

fn function(function: StringFunction, args: Vec<Expr>) -> Expr {
    Expr::new(Location::origin(), ExprKind::Function { function, args })
}

fn view(statements: &[Statement], index: usize) -> &aggbalancer_sql::CreateView {
    match &statements[index] {
        Statement::CreateView(view) => view,
        other => panic!("expected a CREATE VIEW at {index}, got {other:?}"),
    }
}

#[test]
fn architecture_example_parses_and_compiles() {
    let sql = "\
CREATE STREAM requests (route STRING, latency_ms DOUBLE, ts TIMESTAMP);

CREATE VIEW slow_routes AS
SELECT route, count(*), avg(latency_ms), max(latency_ms)
FROM requests
WHERE latency_ms > 100
GROUP BY route, TUMBLE(ts, INTERVAL '1' MINUTE);";

    let statements = parse(sql).expect("architecture example must parse");
    assert_eq!(statements.len(), 2);

    let stream = match &statements[0] {
        Statement::CreateStream(stream) => stream,
        other => panic!("expected CREATE STREAM, got {other:?}"),
    };
    assert_eq!(stream.name, "requests");
    let columns: Vec<(&str, ColumnType)> = stream
        .schema
        .columns()
        .iter()
        .map(|column| (column.name.as_str(), column.ty))
        .collect();
    assert_eq!(
        columns,
        vec![
            ("route", ColumnType::String),
            ("latency_ms", ColumnType::Double),
            ("ts", ColumnType::Timestamp),
        ]
    );

    let catalog = Catalog::from_statements(&statements);
    let view = view(&statements, 1);
    assert_eq!(view.name, "slow_routes");
    assert_eq!(view.from, "requests");
    assert_eq!(view.select.len(), 4);
    assert_eq!(view.group_by.len(), 2);
    assert!(matches!(view.group_by[1], GroupItem::Tumble(_)));

    let plan = compile_view(view, &catalog).expect("view must compile");
    assert_eq!(plan.source_stream(), "requests");
    assert_eq!(plan.view(), "slow_routes");
    assert_eq!(plan.window().map(|window| window.size_ms()), Some(60_000));
    assert_eq!(plan.allowed_lateness_ms(), 0);

    let filter = plan.filter().expect("WHERE filter");
    match filter {
        PlanExpr::Binary { op, left, right } => {
            assert_eq!(*op, PlanBinaryOp::Gt);
            assert_eq!(**left, PlanExpr::Column("latency_ms".to_owned()));
            assert_eq!(**right, PlanExpr::Literal(Value::Int(100)));
        }
        other => panic!("unexpected filter shape: {other:?}"),
    }

    let aggregate = plan.aggregate().expect("aggregate stage");
    assert_eq!(aggregate.group_keys.len(), 1);
    assert_eq!(aggregate.group_keys[0].output, "route");
    assert_eq!(
        aggregate.group_keys[0].expr,
        PlanExpr::Column("route".to_owned())
    );

    let functions: Vec<AggregateFunc> = aggregate
        .aggregates
        .iter()
        .map(|spec| spec.function)
        .collect();
    assert_eq!(
        functions,
        vec![AggregateFunc::Count, AggregateFunc::Avg, AggregateFunc::Max]
    );
    assert_eq!(
        aggregate.aggregates[0].input,
        Some(PlanExpr::Literal(Value::Int(1))),
        "count(*) must be lowered to count over a literal as the plan crate expects"
    );
    assert_eq!(
        aggregate.aggregates[1].input,
        Some(PlanExpr::Column("latency_ms".to_owned()))
    );
    assert_eq!(
        aggregate.aggregates[2].input,
        Some(PlanExpr::Column("latency_ms".to_owned()))
    );
}

#[test]
fn operator_precedence_is_standard() {
    let sql = "CREATE VIEW v AS SELECT a + b * c = d AND NOT e OR f \
               FROM s GROUP BY TUMBLE(ts, INTERVAL '1' SECOND);";
    let statements = parse(sql).expect("precedence expression must parse");
    let view = view(&statements, 0);

    let expected = binary(
        BinaryOp::Or,
        binary(
            BinaryOp::And,
            binary(
                BinaryOp::Eq,
                binary(
                    BinaryOp::Add,
                    column("a"),
                    binary(BinaryOp::Mul, column("b"), column("c")),
                ),
                column("d"),
            ),
            unary_not(column("e")),
        ),
        column("f"),
    );
    assert_eq!(view.select[0].expr, SelectExpr::Expr(expected));
}

#[test]
fn subtraction_and_division_are_left_associative() {
    let sql = "CREATE VIEW v AS SELECT a - b - c / d / e FROM s \
               GROUP BY TUMBLE(ts, INTERVAL '1' SECOND);";
    let statements = parse(sql).expect("expression must parse");
    let view = view(&statements, 0);
    let expected = binary(
        BinaryOp::Sub,
        binary(BinaryOp::Sub, column("a"), column("b")),
        binary(
            BinaryOp::Div,
            binary(BinaryOp::Div, column("c"), column("d")),
            column("e"),
        ),
    );
    assert_eq!(view.select[0].expr, SelectExpr::Expr(expected));
}

#[test]
fn case_forms_are_parsed() {
    let sql = "CREATE VIEW v AS \
               SELECT CASE WHEN x > 1 THEN 'big' ELSE 'small' END, \
                      CASE y WHEN 1 THEN 'one' WHEN 2 THEN 'two' END \
               FROM s GROUP BY TUMBLE(ts, INTERVAL '1' MINUTE);";
    let statements = parse(sql).expect("CASE must parse");
    let view = view(&statements, 0);

    let searched = match &view.select[0].expr {
        SelectExpr::Expr(expr) => expr,
        other => panic!("expected expression, got {other:?}"),
    };
    match &searched.kind {
        ExprKind::Case {
            operand,
            branches,
            otherwise,
        } => {
            assert!(operand.is_none());
            assert_eq!(branches.len(), 1);
            assert_eq!(branches[0].0, binary(BinaryOp::Gt, column("x"), integer(1)));
            assert_eq!(branches[0].1, string("big"));
            assert_eq!(otherwise.as_deref(), Some(&string("small")));
        }
        other => panic!("unexpected searched CASE shape: {other:?}"),
    }

    let simple = match &view.select[1].expr {
        SelectExpr::Expr(expr) => expr,
        other => panic!("expected expression, got {other:?}"),
    };
    match &simple.kind {
        ExprKind::Case {
            operand,
            branches,
            otherwise,
        } => {
            assert_eq!(operand.as_deref(), Some(&column("y")));
            assert_eq!(branches.len(), 2);
            assert_eq!(branches[0], (integer(1), string("one")));
            assert_eq!(branches[1], (integer(2), string("two")));
            assert!(otherwise.is_none());
        }
        other => panic!("unexpected simple CASE shape: {other:?}"),
    }
}

#[test]
fn string_functions_are_parsed_case_insensitively() {
    let sql = "CREATE VIEW v AS \
               SELECT LOWER(name), Upper(name), length(name), CONCAT(name, '!') \
               FROM s GROUP BY TUMBLE(ts, INTERVAL '1' MINUTE);";
    let statements = parse(sql).expect("string functions must parse");
    let view = view(&statements, 0);

    let expected = [
        function(StringFunction::Lower, vec![column("name")]),
        function(StringFunction::Upper, vec![column("name")]),
        function(StringFunction::Length, vec![column("name")]),
        function(StringFunction::Concat, vec![column("name"), string("!")]),
    ];
    for (item, expected) in view.select.iter().zip(expected) {
        assert_eq!(item.expr, SelectExpr::Expr(expected));
    }
}

#[test]
fn comments_escaping_and_literal_forms() {
    let sql = "-- leading comment\n\
               CREATE STREAM s (route STRING, ok BOOL, ts TIMESTAMP); -- stream comment\n\
               CREATE VIEW v AS\n\
               SELECT route, -- the group key\n\
                      count(*) -- rows\n\
               FROM s\n\
               WHERE ok = TRUE AND route = 'it''s' AND 1.5 >= 1\n\
               GROUP BY route, TUMBLE(ts, INTERVAL '1' HOUR); -- trailing comment";
    let statements = parse(sql).expect("comments and escapes must parse");
    assert_eq!(statements.len(), 2);
    let view = view(&statements, 1);
    let filter = view.filter.as_ref().expect("WHERE");

    let expected = binary(
        BinaryOp::And,
        binary(
            BinaryOp::And,
            binary(
                BinaryOp::Eq,
                column("ok"),
                Expr::new(Location::origin(), ExprKind::Bool(true)),
            ),
            binary(BinaryOp::Eq, column("route"), string("it's")),
        ),
        binary(BinaryOp::Ge, float(1.5), integer(1)),
    );
    assert_eq!(filter, &expected);
    match view.group_by[1] {
        GroupItem::Tumble(ref tumble) => assert_eq!(tumble.size_ms, 3_600_000),
        ref other => panic!("expected TUMBLE, got {other:?}"),
    }
}

#[test]
fn keywords_are_case_insensitive_and_identifiers_preserve_case() {
    let sql = "create stream Requests (Route STRING, TS TIMESTAMP);\n\
               CREATE VIEW V AS SELECT ROUTE, COUNT(*), AVG(1) \
               FROM Requests GROUP BY ROUTE, tumble(TS, interval '1' day);";
    let statements = parse(sql).expect("keywords must be case-insensitive");
    let stream = match &statements[0] {
        Statement::CreateStream(stream) => stream,
        other => panic!("expected CREATE STREAM, got {other:?}"),
    };
    assert_eq!(stream.name, "Requests");
    assert_eq!(stream.schema.columns[0].name, "Route");
    assert_eq!(stream.schema.columns[1].name, "TS");

    let view = view(&statements, 1);
    assert_eq!(view.name, "V");
    assert_eq!(view.from, "Requests");
    assert_eq!(view.select[0].expr, SelectExpr::Expr(column("ROUTE")));
    match view.group_by[1] {
        GroupItem::Tumble(ref tumble) => assert_eq!(tumble.size_ms, 86_400_000),
        ref other => panic!("expected TUMBLE, got {other:?}"),
    }
}

#[test]
fn create_view_compiles_against_a_catalog_with_aliases() {
    let sql = "\
CREATE STREAM requests (route STRING, latency_ms DOUBLE, ts TIMESTAMP);
CREATE VIEW v AS
SELECT route, count(*) AS n, avg(latency_ms) AS mean
FROM requests
GROUP BY route, TUMBLE(ts, INTERVAL '10' SECOND);";
    let statements = parse(sql).expect("valid SQL");
    let catalog = Catalog::from_statements(&statements);
    let view = view(&statements, 1);
    let plan = compile_view(view, &catalog).expect("view must compile");
    let aggregate = plan.aggregate().expect("aggregate stage");
    assert_eq!(
        aggregate
            .aggregates
            .iter()
            .map(|spec| spec.output.as_str())
            .collect::<Vec<_>>(),
        vec!["n", "mean"]
    );
    assert_eq!(plan.window().map(|window| window.size_ms()), Some(10_000));
}

#[test]
fn expression_over_group_keys_is_allowed() {
    let sql = "\
CREATE STREAM requests (route STRING, ts TIMESTAMP);
CREATE VIEW v AS
SELECT lower(route) AS route_lower, count(*)
FROM requests
GROUP BY route, TUMBLE(ts, INTERVAL '1' MINUTE);";
    let statements = parse(sql).expect("valid SQL");
    let catalog = Catalog::from_statements(&statements);
    let plan = compile_view(view(&statements, 1), &catalog).expect("derived group key");
    let aggregate = plan.aggregate().expect("aggregate stage");
    assert_eq!(aggregate.group_keys.len(), 2);
    assert_eq!(aggregate.group_keys[0].output, "route");
    assert_eq!(aggregate.group_keys[1].output, "route_lower");
    assert!(matches!(
        aggregate.group_keys[1].expr,
        PlanExpr::Function { .. }
    ));
}

#[test]
fn modulo_is_lowered_to_the_plan_expression_language() {
    let sql = "\
CREATE STREAM requests (n INT, ts TIMESTAMP);
CREATE VIEW v AS
SELECT count(*)
FROM requests
WHERE n % 2 = 0
GROUP BY TUMBLE(ts, INTERVAL '1' MINUTE);";
    let statements = parse(sql).expect("valid SQL");
    let catalog = Catalog::from_statements(&statements);
    let plan = compile_view(view(&statements, 1), &catalog).expect("modulo must compile");
    match plan.filter().expect("filter") {
        PlanExpr::Binary { op, left, .. } => {
            assert_eq!(*op, PlanBinaryOp::Eq);
            assert!(matches!(
                **left,
                PlanExpr::Binary {
                    op: PlanBinaryOp::Sub,
                    ..
                }
            ));
        }
        other => panic!("unexpected filter: {other:?}"),
    }
}

#[test]
fn create_stream_rejects_duplicate_columns() {
    let sql = "CREATE STREAM s (a INT, b STRING, a DOUBLE);";
    let error = parse(sql).expect_err("duplicate column must fail");
    assert_eq!(error.offset, sql.rfind("a DOUBLE").expect("second a"));
    assert_eq!(error.line, 1);
    assert_eq!(error.column, error.offset + 1);
    assert!(error.message.contains("duplicate column 'a'"));
}

#[test]
fn multiple_statements_are_returned_in_order() {
    let sql = "\
-- first
CREATE STREAM a (x INT, ts TIMESTAMP);
CREATE STREAM b (y STRING, ts TIMESTAMP);
CREATE VIEW c AS SELECT x, count(*) FROM a \
GROUP BY x, TUMBLE(ts, INTERVAL '1' MINUTE);
";
    let statements = parse(sql).expect("multiple statements must parse");
    assert_eq!(statements.len(), 3);
    assert!(matches!(statements[0], Statement::CreateStream(_)));
    assert!(matches!(statements[1], Statement::CreateStream(_)));
    assert!(matches!(statements[2], Statement::CreateView(_)));
    let catalog = Catalog::from_statements(&statements);
    assert_eq!(catalog.names().collect::<Vec<_>>(), vec!["a", "b"]);
    compile_view(view(&statements, 2), &catalog).expect("third statement compiles");
}

#[test]
fn empty_and_comment_only_input_is_empty() {
    assert!(parse("").expect("empty input").is_empty());
    assert!(
        parse("  -- only a comment\n")
            .expect("comment input")
            .is_empty()
    );
    assert!(parse(";;;").expect("semicolons").is_empty());
}

#[test]
fn catalog_iteration_is_deterministic() {
    let sql = "CREATE STREAM z (a INT);\
               CREATE STREAM a (b INT);\
               CREATE STREAM m (c INT);";
    let statements = parse(sql).expect("valid SQL");
    let catalog = Catalog::from_statements(&statements);
    assert_eq!(catalog.names().collect::<Vec<_>>(), vec!["a", "m", "z"]);
    assert_eq!(
        catalog.iter().map(|(name, _)| name).collect::<Vec<_>>(),
        vec!["a", "m", "z"]
    );
}
