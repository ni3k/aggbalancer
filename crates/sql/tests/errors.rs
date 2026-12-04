//! Diagnostics: every error names the construct and carries a source location.

use aggbalancer_sql::{Catalog, CreateView, SqlError, Statement, compile_view, parse};

fn compile_error(sql: &str) -> (Catalog, SqlError) {
    let statements = parse(sql).expect("test SQL must parse");
    let catalog = Catalog::from_statements(&statements);
    let view: &CreateView = statements
        .iter()
        .find_map(|statement| match statement {
            Statement::CreateView(view) => Some(view),
            _ => None,
        })
        .expect("test SQL must contain a view");
    let error = compile_view(view, &catalog).expect_err("view must fail to compile");
    (catalog, error)
}

fn assert_error(
    error: &SqlError,
    offset: usize,
    line: usize,
    column: usize,
    message_contains: &str,
) {
    assert_eq!(error.offset, offset, "byte offset: {error}");
    assert_eq!(error.line, line, "line: {error}");
    assert_eq!(error.column, column, "column: {error}");
    assert!(
        error.message.contains(message_contains),
        "expected message to contain {message_contains:?}, got {:?}",
        error.message
    );
}

#[test]
fn missing_from_reports_the_clause_token() {
    let sql = "CREATE VIEW v AS SELECT route GROUP BY route;";
    let error = parse(sql).expect_err("missing FROM must fail");
    assert_error(&error, 30, 1, 31, "expected FROM");
}

#[test]
fn unknown_column_reports_the_column_reference() {
    let sql = "\
CREATE STREAM requests (route STRING, latency_ms DOUBLE, ts TIMESTAMP);
CREATE VIEW bad AS
SELECT route, avg(missing)
FROM requests
GROUP BY route, TUMBLE(ts, INTERVAL '1' MINUTE);";
    let (_, error) = compile_error(sql);
    assert_error(&error, 109, 3, 19, "unknown column 'missing'");
}

#[test]
fn unknown_stream_reports_the_from_name() {
    let sql = "\
CREATE STREAM requests (route STRING, ts TIMESTAMP);
CREATE VIEW bad AS
SELECT route, count(*)
FROM missing_stream
GROUP BY route, TUMBLE(ts, INTERVAL '1' MINUTE);";
    let (_, error) = compile_error(sql);
    assert_error(&error, 100, 4, 6, "unknown stream 'missing_stream'");
}

#[test]
fn avg_on_string_reports_the_argument() {
    let sql = "\
CREATE STREAM requests (route STRING, ts TIMESTAMP);
CREATE VIEW bad AS
SELECT avg(route)
FROM requests
GROUP BY route, TUMBLE(ts, INTERVAL '1' MINUTE);";
    let (_, error) = compile_error(sql);
    // `avg(` starts at offset 79, so the `route` argument starts at 83.
    assert_error(&error, 83, 3, 12, "avg requires a numeric argument");
}

#[test]
fn tumble_on_non_timestamp_reports_the_timestamp_expression() {
    let sql = "\
CREATE STREAM requests (route STRING, latency_ms DOUBLE, ts TIMESTAMP);
CREATE VIEW bad AS
SELECT route, count(*)
FROM requests
GROUP BY route, TUMBLE(latency_ms, INTERVAL '1' MINUTE);";
    let (_, error) = compile_error(sql);
    // `TUMBLE(` starts at offset 144; `latency_ms` starts at 151.
    assert_error(&error, 151, 5, 24, "TUMBLE requires a TIMESTAMP");
}

#[test]
fn where_on_non_bool_reports_the_predicate() {
    let sql = "\
CREATE STREAM requests (route STRING, latency_ms DOUBLE, ts TIMESTAMP);
CREATE VIEW bad AS
SELECT route, count(*)
FROM requests
WHERE latency_ms
GROUP BY route, TUMBLE(ts, INTERVAL '1' MINUTE);";
    let (_, error) = compile_error(sql);
    // `WHERE ` starts at offset 128; the predicate starts at 134.
    assert_error(&error, 134, 5, 7, "WHERE requires a BOOL");
}

#[test]
fn unknown_aggregate_reports_the_function_name() {
    let sql = "\
CREATE VIEW bad AS
SELECT median(route)
FROM requests
GROUP BY route, TUMBLE(ts, INTERVAL '1' MINUTE);";
    let error = parse(sql).expect_err("unknown aggregate must fail");
    assert_error(&error, 26, 2, 8, "unknown aggregate");
}

#[test]
fn aggregate_without_a_tumble_is_unsupported_in_v0() {
    let sql = "\
CREATE STREAM requests (route STRING, ts TIMESTAMP);
CREATE VIEW bad AS
SELECT count(*)
FROM requests
GROUP BY route;";
    let (_, error) = compile_error(sql);
    assert_error(
        &error,
        79,
        3,
        8,
        "aggregate functions require GROUP BY with a TUMBLE",
    );
}

#[test]
fn unterminated_string_reports_the_opening_quote() {
    let sql = "CREATE VIEW bad AS\nSELECT 'oops";
    let error = parse(sql).expect_err("unterminated string must fail");
    assert_error(&error, 26, 2, 8, "unterminated string");
}

#[test]
fn trailing_tokens_report_the_first_extra_token() {
    let sql = "CREATE STREAM s (a INT) nonsense;";
    let error = parse(sql).expect_err("trailing tokens must fail");
    assert_error(&error, 24, 1, 25, "trailing tokens");
}

#[test]
fn malformed_input_never_panics() {
    let inputs = [
        "CREATE",
        "CREATE STREAM",
        "CREATE STREAM s (",
        "CREATE STREAM s (a)",
        "CREATE STREAM s (a WAT);",
        "CREATE STREAM s (a INT",
        "CREATE VIEW",
        "CREATE VIEW v AS",
        "CREATE VIEW v AS SELECT",
        "CREATE VIEW v AS SELECT x FROM s",
        "CREATE VIEW v AS SELECT x FROM s GROUP BY",
        "CREATE VIEW v AS SELECT x FROM s GROUP BY TUMBLE(ts, INTERVAL '1'",
        "CREATE VIEW v AS SELECT x FROM s GROUP BY TUMBLE(ts, INTERVAL 'x' MINUTE);",
        "CREATE VIEW v AS SELECT x FROM s GROUP BY TUMBLE(ts, INTERVAL '-1' MINUTE);",
        "CREATE VIEW v AS SELECT x FROM s GROUP BY TUMBLE(ts, INTERVAL '1' FORTNIGHT);",
        "CREATE VIEW v AS SELECT * FROM s GROUP BY x;",
        "CREATE VIEW v AS SELECT (1 + ) FROM s GROUP BY x;",
        "CREATE VIEW v AS SELECT CASE FROM s GROUP BY x;",
        "CREATE VIEW v AS SELECT CASE WHEN x THEN END FROM s GROUP BY x;",
        "SELECT 'unterminated",
        "@",
        "!",
        "CREATE STREAM s (a INT);; garbage",
    ];
    for input in inputs {
        let result = std::panic::catch_unwind(|| parse(input));
        assert!(result.is_ok(), "parser panicked on {input:?}");
        assert!(result.unwrap().is_err(), "expected an error for {input:?}");
    }
}
