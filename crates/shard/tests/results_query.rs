use aggbalancer_core::ObjectStore;
use aggbalancer_objstore::MemoryStore;
use aggbalancer_plan::{AggregateSpec, Engine, Event, Expr, GroupKey, OutputRow, Plan, Row, Value};
use aggbalancer_shard::QueryService;
use aggbalancer_shard::query::QueryError;
use aggbalancer_shard::results::{
    ResultError, ResultSink, decode_window_segment, encode_window_segment, parse_result_key,
    result_key,
};

const VIEW: &str = "requests_by_route";
const SHARD: u32 = 7;
const WINDOW: i64 = 1_000;

fn make_row(view: &str, window_start: i64, group: Vec<Value>) -> OutputRow {
    let mut values = Row::new();
    values.insert("group0".to_owned(), group[0].clone());
    values.insert("n".to_owned(), Value::Int(1));
    OutputRow {
        view: view.to_owned(),
        window_start: Some(window_start),
        window_end: Some(window_start + WINDOW),
        group,
        values,
    }
}

fn row_with(
    view: &str,
    window_start: i64,
    group: Vec<Value>,
    values: &[(&str, Value)],
) -> OutputRow {
    let mut columns = Row::new();
    for (name, value) in values {
        columns.insert((*name).to_owned(), value.clone());
    }
    OutputRow {
        view: view.to_owned(),
        window_start: Some(window_start),
        window_end: Some(window_start + WINDOW),
        group,
        values: columns,
    }
}

#[tokio::test]
async fn value_codec_round_trips_every_variant_and_multiple_groups() {
    let store = MemoryStore::new();
    let sink = ResultSink::new(store.clone(), SHARD);

    let all_values = [
        ("null", Value::Null),
        ("int", Value::Int(-42)),
        ("float", Value::Float(1.25)),
        ("neg_zero", Value::Float(-0.0)),
        ("nan", Value::Float(f64::NAN)),
        ("inf", Value::Float(f64::INFINITY)),
        ("neg_inf", Value::Float(f64::NEG_INFINITY)),
        ("str", Value::Str("héllo/world".to_owned())),
        ("bool", Value::Bool(true)),
        ("timestamp", Value::Timestamp(-123_456)),
    ];

    let first = row_with(
        VIEW,
        1_000,
        vec![Value::Str("alpha".to_owned())],
        &all_values,
    );
    let second = row_with(
        VIEW,
        1_000,
        vec![Value::Str("beta".to_owned()), Value::Int(2)],
        &[("n", Value::Int(9)), ("ok", Value::Bool(false))],
    );

    sink.write_closed_batch([second.clone(), first.clone()])
        .await
        .unwrap();

    let key = result_key(VIEW, SHARD, 1_000);
    let stored = store.get(&key).await.unwrap().expect("window object");
    let body: serde_json::Value = serde_json::from_slice(&stored.data).unwrap();
    assert_eq!(body["view"], VIEW);
    assert_eq!(body["window_start"], 1_000);
    let rows = body["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 2);
    // Groups are sorted by Value's total order: "alpha" before "beta".
    assert_eq!(rows[0]["group"][0]["v"], "alpha");
    assert_eq!(rows[1]["group"][0]["v"], "beta");

    let read = sink.read_closed(VIEW, 1_000).await.unwrap();
    assert_eq!(read, vec![first, second]);
    assert_eq!(sink.read_window(VIEW, 1_000).await.unwrap(), read);
}

#[tokio::test]
async fn re_emitting_a_window_overwrites_without_duplicating() {
    let store = MemoryStore::new();
    let sink = ResultSink::new(store.clone(), SHARD);
    let rows = vec![
        make_row(VIEW, 5_000, vec![Value::Str("a".to_owned())]),
        make_row(VIEW, 5_000, vec![Value::Str("b".to_owned())]),
    ];

    sink.write_closed_batch(rows.clone()).await.unwrap();
    let key = result_key(VIEW, SHARD, 5_000);
    let before = store.get(&key).await.unwrap().unwrap();

    // A recovery re-emits the same window in a different order, then row by
    // row. Neither operation may append, duplicate, or change the body.
    sink.write_closed_batch(rows.iter().rev().cloned().collect::<Vec<_>>())
        .await
        .unwrap();
    for row in &rows {
        sink.write_closed(&row.clone()).await.unwrap();
    }

    let after = store.get(&key).await.unwrap().unwrap();
    assert_eq!(before.data, after.data);
    assert_eq!(before.meta.etag, after.meta.etag);
    assert_eq!(sink.read_closed(VIEW, 5_000).await.unwrap().len(), 2);

    let queried = QueryService::new(store.clone(), SHARD)
        .query(VIEW, SHARD, 0, 10_000, &[])
        .await
        .unwrap();
    assert_eq!(queried, rows);

    // Writing a new group merges into the same window object.
    let extra = make_row(VIEW, 5_000, vec![Value::Str("c".to_owned())]);
    sink.write_closed(extra.clone()).await.unwrap();
    assert_eq!(sink.read_closed(VIEW, 5_000).await.unwrap().len(), 3);
    assert_eq!(sink.read_closed(VIEW, 5_000).await.unwrap()[2], extra);
}

#[tokio::test]
async fn query_unions_open_and_closed_with_ordering_range_and_closed_wins() {
    let store = MemoryStore::new();
    let sink = ResultSink::new(store.clone(), SHARD);
    let service = QueryService::new(store.clone(), SHARD);

    let closed_a = row_with(
        VIEW,
        1_000,
        vec![Value::Str("a".to_owned())],
        &[("n", Value::Int(10))],
    );
    let closed_b = row_with(
        VIEW,
        1_000,
        vec![Value::Str("b".to_owned())],
        &[("n", Value::Int(20))],
    );
    sink.write_closed_batch([closed_b.clone(), closed_a.clone()])
        .await
        .unwrap();
    sink.write_closed(make_row(VIEW, 2_000, vec![Value::Str("z".to_owned())]))
        .await
        .unwrap();

    let open_in_closed_window = row_with(
        VIEW,
        1_000,
        vec![Value::Str("a".to_owned())],
        &[("n", Value::Int(999))],
    );
    let open_same_window_other_group = make_row(VIEW, 1_000, vec![Value::Str("q".to_owned())]);
    let open_next_window = make_row(VIEW, 3_000, vec![Value::Str("c".to_owned())]);
    let open_out_of_range = make_row(VIEW, 9_000, vec![Value::Str("d".to_owned())]);
    let open_other_view = make_row("other_view", 3_000, vec![Value::Str("d".to_owned())]);

    let open_rows = vec![
        open_next_window.clone(),
        open_in_closed_window,
        open_same_window_other_group.clone(),
        open_out_of_range,
        open_other_view,
    ];

    let rows = service
        .query(VIEW, SHARD, 0, 5_000, &open_rows)
        .await
        .unwrap();
    let summary: Vec<(Option<i64>, Vec<Value>)> = rows
        .iter()
        .map(|row| (row.window_start, row.group.clone()))
        .collect();
    assert_eq!(
        summary,
        vec![
            (Some(1_000), vec![Value::Str("a".to_owned())]),
            (Some(1_000), vec![Value::Str("b".to_owned())]),
            // The 2_000 window is closed and authoritative.
            (Some(2_000), vec![Value::Str("z".to_owned())]),
            // The 3_000 window has no closed result, so the open row fills it.
            (Some(3_000), vec![Value::Str("c".to_owned())]),
        ]
    );
    assert_eq!(rows[0].get("n"), Some(&Value::Int(10)));

    // Range filtering applies to both closed and open rows.
    let ranged = service
        .query(VIEW, SHARD, 1_500, 4_000, &open_rows)
        .await
        .unwrap();
    assert_eq!(
        ranged
            .iter()
            .map(|row| row.window_start)
            .collect::<Vec<_>>(),
        vec![Some(2_000), Some(3_000)]
    );

    // A closed window with only one group suppresses every open group for that
    // window, not just the matching group.
    let only_a = service
        .query(VIEW, SHARD, 1_000, 1_001, &[open_same_window_other_group])
        .await
        .unwrap();
    assert_eq!(only_a.len(), 2);
    assert!(only_a.iter().all(|row| row.window_start == Some(1_000)));
}

#[tokio::test]
async fn corrupt_missing_and_extra_field_objects_are_typed_errors() {
    let store = MemoryStore::new();
    let sink = ResultSink::new(store.clone(), SHARD);
    let key = result_key(VIEW, SHARD, 1_000);

    store
        .put(&key, b"{ this is not json".to_vec())
        .await
        .unwrap();
    match sink.read_closed(VIEW, 1_000).await {
        Err(ResultError::BadJson { .. }) => {}
        other => panic!("expected BadJson, got {other:?}"),
    }

    store
        .put(
            &key,
            br#"{"version":1,"view":"requests_by_route","window_start":1000,"rows":[]}"#.to_vec(),
        )
        .await
        .unwrap();
    match sink.read_closed(VIEW, 1_000).await {
        Err(ResultError::BadSchema { .. }) => {}
        other => panic!("expected BadSchema for missing window_end, got {other:?}"),
    }

    store.delete(&key).await.unwrap();
    sink.write_closed(make_row(VIEW, 1_000, vec![Value::Str("a".to_owned())]))
        .await
        .unwrap();
    let body = store.get(&key).await.unwrap().unwrap().data;
    let mut document: serde_json::Value = serde_json::from_slice(&body).unwrap();
    document
        .as_object_mut()
        .unwrap()
        .insert("unexpected".to_owned(), serde_json::Value::Bool(true));
    store
        .put(&key, serde_json::to_vec(&document).unwrap())
        .await
        .unwrap();
    match sink.read_closed(VIEW, 1_000).await {
        Err(ResultError::BadSchema { .. }) => {}
        other => panic!("expected BadSchema for extra field, got {other:?}"),
    }

    let service = QueryService::new(store.clone(), SHARD);
    match service.query(VIEW, SHARD, 0, 2_000, &[]).await {
        Err(QueryError::Result(ResultError::BadSchema { .. })) => {}
        other => panic!("expected query BadSchema, got {other:?}"),
    }

    let missing_key = result_key(VIEW, SHARD, 9_000);
    match sink.read_closed_key(&missing_key).await {
        Err(ResultError::NotFound(found)) => assert_eq!(found, missing_key),
        other => panic!("expected NotFound, got {other:?}"),
    }
}

#[tokio::test]
async fn unknown_view_or_no_rows_in_range_is_not_found() {
    let store = MemoryStore::new();
    let service = QueryService::new(store.clone(), SHARD);
    let sink = ResultSink::new(store.clone(), SHARD);

    match service.query("does_not_exist", SHARD, 0, 1_000, &[]).await {
        Err(QueryError::NotFound(message)) => {
            assert!(message.contains("does_not_exist"));
        }
        other => panic!("expected NotFound for unknown view, got {other:?}"),
    }

    sink.write_closed(make_row(VIEW, 5_000, vec![Value::Str("a".to_owned())]))
        .await
        .unwrap();
    match service.query(VIEW, SHARD, 0, 1_000, &[]).await {
        Err(QueryError::NotFound(message)) => {
            assert!(message.contains(VIEW));
            assert!(message.contains("[0, 1000)"));
        }
        other => panic!("expected NotFound for empty range, got {other:?}"),
    }

    // The same window on another shard is not visible.
    match service.query(VIEW, SHARD + 1, 0, 10_000, &[]).await {
        Err(QueryError::NotFound(_)) => {}
        other => panic!("expected NotFound for other shard, got {other:?}"),
    }
}

#[tokio::test]
async fn window_key_encoding_is_distinct_stable_and_round_trips() {
    let samples = [
        i64::MIN,
        -9_223_372_036_854_775_000,
        -2,
        -1,
        0,
        1,
        42,
        1_000,
        i64::MAX,
    ];

    let mut seen = std::collections::BTreeSet::new();
    for value in samples {
        let encoded = encode_window_segment(value);
        assert_eq!(encoded.len(), 20, "segment {encoded:?} has wrong width");
        assert_eq!(decode_window_segment(&encoded), Some(value));
        assert!(seen.insert(encoded.clone()), "duplicate segment {encoded}");
        // Stable across calls.
        assert_eq!(encoded, encode_window_segment(value));
    }

    assert_eq!(encode_window_segment(-1), "-0000000000000000001");
    assert_eq!(encode_window_segment(1), "00000000000000000001");
    assert_ne!(
        result_key(VIEW, 1, -1),
        result_key(VIEW, 1, 1),
        "negative and positive windows must not collide"
    );
    assert_ne!(
        result_key(VIEW, 1, 5),
        result_key(VIEW, 10, 5),
        "shard boundaries must not collide"
    );

    let key = result_key(VIEW, SHARD, -1_000);
    let parsed = parse_result_key(&key).unwrap();
    assert_eq!(parsed.view, VIEW);
    assert_eq!(parsed.shard, SHARD);
    assert_eq!(parsed.window_start, -1_000);
    assert_eq!(parse_result_key("results/only-two"), None);
}

#[tokio::test]
async fn negative_window_results_are_written_and_queried_numerically() {
    let store = MemoryStore::new();
    let sink = ResultSink::new(store.clone(), SHARD);
    let service = QueryService::new(store.clone(), SHARD);

    let newer = make_row(VIEW, -1_000, vec![Value::Str("newer".to_owned())]);
    let older = make_row(VIEW, -2_000, vec![Value::Str("older".to_owned())]);
    sink.write_closed_batch([newer.clone(), older.clone()])
        .await
        .unwrap();

    let rows = service.query(VIEW, SHARD, -3_000, 0, &[]).await.unwrap();
    assert_eq!(
        rows.iter()
            .map(|row| (row.window_start, row.group[0].clone()))
            .collect::<Vec<_>>(),
        vec![
            (Some(-2_000), Value::Str("older".to_owned())),
            (Some(-1_000), Value::Str("newer".to_owned())),
        ]
    );
}

#[tokio::test]
async fn query_engine_convenience_reads_open_rows_without_closing_them() {
    let store = MemoryStore::new();
    let service = QueryService::new(store.clone(), SHARD);
    let plan = Plan::builder("requests")
        .tumbling(WINDOW)
        .aggregate(
            vec![GroupKey::new("route", Expr::column("route"))],
            vec![AggregateSpec::count_all("n")],
        )
        .sink(VIEW)
        .build()
        .unwrap()
        .compile()
        .unwrap();
    let mut engine = Engine::new(plan);

    let mut fields = Row::new();
    fields.insert("route".to_owned(), Value::Str("a".to_owned()));
    engine.push(Event::new(100, fields)).unwrap();
    assert_eq!(engine.open_window_count(), 1);

    let rows = service
        .query_engine(VIEW, SHARD, 0, WINDOW, &engine)
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].window_start, Some(0));
    assert_eq!(rows[0].group, vec![Value::Str("a".to_owned())]);
    assert_eq!(rows[0].get("n"), Some(&Value::Int(1)));
    // The convenience wrapper does not mutate or close the engine.
    assert_eq!(engine.open_window_count(), 1);

    // A closed result for the same window is authoritative over the open row.
    let sink = ResultSink::new(store.clone(), SHARD);
    sink.write_closed(row_with(
        VIEW,
        0,
        vec![Value::Str("closed".to_owned())],
        &[("n", Value::Int(5))],
    ))
    .await
    .unwrap();
    let closed = service
        .query_engine(VIEW, SHARD, 0, WINDOW, &engine)
        .await
        .unwrap();
    assert_eq!(closed.len(), 1);
    assert_eq!(closed[0].group, vec![Value::Str("closed".to_owned())]);
}

#[tokio::test]
async fn free_functions_accept_a_borrowed_store() {
    let store = MemoryStore::new();
    let row = make_row(VIEW, 1_000, vec![Value::Str("a".to_owned())]);
    aggbalancer_shard::results::write_closed(&store, SHARD, &row)
        .await
        .unwrap();
    let rows = aggbalancer_shard::query::query(&store, VIEW, SHARD, 0, 2_000, &[])
        .await
        .unwrap();
    assert_eq!(rows, vec![row]);
}
