//! Window boundaries, lateness, determinism and state recovery.

use aggbalancer_plan::{
    AggregateSpec, CompiledPlan, Engine, Event, Expr, GroupKey, OutputRow, Plan, PlanError, Row,
    Value, WindowSpec,
};

fn aggregation_plan(size_ms: i64, lateness_ms: i64) -> CompiledPlan {
    Plan::builder("requests")
        .window(WindowSpec::tumbling(size_ms))
        .allowed_lateness_ms(lateness_ms)
        .aggregate(
            vec![GroupKey::new("route", Expr::column("route"))],
            vec![
                AggregateSpec::count_all("n"),
                AggregateSpec::sum("total", Expr::column("value")),
                AggregateSpec::min("lo", Expr::column("value")),
                AggregateSpec::max("hi", Expr::column("value")),
                AggregateSpec::avg("mean", Expr::column("value")),
            ],
        )
        .sink("route_stats")
        .compile()
        .expect("valid plan")
}

fn event(time_ms: i64, route: &str, value: i64) -> Event {
    let mut fields = Row::new();
    fields.insert("route".into(), Value::Str(route.into()));
    fields.insert("value".into(), Value::Int(value));
    Event::new(time_ms, fields)
}

fn int(row: &OutputRow, column: &str) -> i64 {
    match row.get(column) {
        Some(Value::Int(value)) => *value,
        other => panic!("expected int in {column}, got {other:?}"),
    }
}

fn float(row: &OutputRow, column: &str) -> f64 {
    match row.get(column) {
        Some(Value::Float(value)) => *value,
        other => panic!("expected float in {column}, got {other:?}"),
    }
}

#[test]
fn tumble_boundaries_are_half_open_and_exact_at_start_and_end() {
    let mut engine = Engine::new(aggregation_plan(1000, 0));

    assert!(engine.push(event(0, "a", 1)).unwrap().is_empty());
    assert!(engine.push(event(999, "a", 2)).unwrap().is_empty());

    // 1000 is the start of the next window and closes [0, 1000).
    let closed = engine.push(event(1000, "a", 3)).unwrap();
    assert_eq!(closed.len(), 1);
    let row = &closed[0];
    assert_eq!(row.window_start, Some(0));
    assert_eq!(row.window_end, Some(1000));
    assert_eq!(int(row, "n"), 2);
    assert_eq!(int(row, "total"), 3);
    assert_eq!(int(row, "lo"), 1);
    assert_eq!(int(row, "hi"), 2);
    assert_eq!(float(row, "mean"), 1.5);
    assert_eq!(engine.open_window_count(), 1);

    assert!(engine.push(event(1999, "a", 1)).unwrap().is_empty());
    let closed = engine.push(event(2000, "a", 5)).unwrap();
    assert_eq!(closed.len(), 1);
    assert_eq!(closed[0].window_start, Some(1000));
    assert_eq!(closed[0].window_end, Some(2000));
    assert_eq!(int(&closed[0], "n"), 2);
    assert_eq!(int(&closed[0], "total"), 4);

    // The event exactly at 2000 went into [2000, 3000).
    let closed = engine.flush().unwrap();
    assert_eq!(closed.len(), 1);
    assert_eq!(closed[0].window_start, Some(2000));
    assert_eq!(int(&closed[0], "n"), 1);
    assert_eq!(engine.open_window_count(), 0);
}

#[test]
fn allowed_lateness_controls_closing_and_late_drops() {
    let mut engine = Engine::new(aggregation_plan(1000, 500));

    assert!(engine.push(event(0, "a", 1)).unwrap().is_empty());
    assert!(engine.push(event(1000, "a", 2)).unwrap().is_empty());
    assert_eq!(engine.watermark(), Some(500));
    assert!(engine.push(event(1000, "a", 2)).unwrap().is_empty());

    // 1500 - 500 = 1000 reaches the end of [0, 1000).
    let closed = engine.push(event(1500, "a", 3)).unwrap();
    assert_eq!(closed.len(), 1);
    assert_eq!(closed[0].window_start, Some(0));
    assert_eq!(int(&closed[0], "n"), 1);

    // Older than the watermark: counted and dropped.
    assert!(engine.push(event(600, "a", 99)).unwrap().is_empty());
    assert_eq!(engine.late_dropped(), 1);

    // Exactly at the watermark is accepted.
    assert!(engine.push(event(1000, "a", 4)).unwrap().is_empty());
    assert_eq!(engine.late_dropped(), 1);

    // Strictly below the watermark is late, even though its window is open.
    assert!(engine.push(event(999, "a", 98)).unwrap().is_empty());
    assert_eq!(engine.late_dropped(), 2);

    // 2000 only advances the watermark to 1500, so [1000, 2000) stays open.
    assert!(engine.push(event(1499, "a", 5)).unwrap().is_empty());
    assert!(engine.push(event(2000, "a", 6)).unwrap().is_empty());
    // 2500 advances the watermark to 2000 and closes [1000, 2000). It contains
    // the two accepted 1000 events, the 1500, the other accepted 1000 and 1499.
    let closed = engine.push(event(2500, "a", 7)).unwrap();
    assert_eq!(closed.len(), 1);
    assert_eq!(closed[0].window_start, Some(1000));
    assert_eq!(int(&closed[0], "n"), 5);
    assert_eq!(int(&closed[0], "total"), 16);
}

#[test]
fn closed_rows_are_sorted_by_window_and_group() {
    let mut engine = Engine::new(aggregation_plan(1000, 0));
    engine.push(event(10, "b", 1)).unwrap();
    engine.push(event(20, "a", 2)).unwrap();
    engine.push(event(30, "c", 3)).unwrap();

    let closed = engine.push(event(1010, "b", 4)).unwrap();
    assert_eq!(closed.len(), 3);
    let groups: Vec<&Value> = closed.iter().map(|row| &row.group[0]).collect();
    assert_eq!(
        groups,
        vec![
            &Value::Str("a".into()),
            &Value::Str("b".into()),
            &Value::Str("c".into())
        ]
    );
    assert!(
        closed
            .iter()
            .all(|row| row.window_start == Some(0) && row.window_end == Some(1000))
    );

    assert!(engine.push(event(1020, "a", 5)).unwrap().is_empty());
    let closed = engine.flush().unwrap();
    assert_eq!(closed.len(), 2);
    assert_eq!(closed[0].window_start, Some(1000));
    assert_eq!(closed[1].window_start, Some(1000));
    assert_eq!(closed[0].group[0], Value::Str("a".into()));
    assert_eq!(closed[1].group[0], Value::Str("b".into()));
}

#[test]
fn transform_filter_case_and_string_functions_execute() {
    let plan = Plan::builder("events")
        .add_transform(
            "double",
            Expr::mul(Expr::column("value"), Expr::literal(Value::Int(2))),
        )
        .add_transform(
            "label",
            Expr::case(
                vec![(
                    Expr::gt(Expr::column("value"), Expr::literal(Value::Int(5))),
                    Expr::upper(Expr::literal(Value::Str("high".into()))),
                )],
                Expr::lower(Expr::literal(Value::Str("LOW".into()))),
            ),
        )
        .filter(Expr::gt(
            Expr::column("double"),
            Expr::literal(Value::Int(5)),
        ))
        .window(WindowSpec::tumbling(1000))
        .aggregate(
            vec![GroupKey::new("label", Expr::column("label"))],
            vec![
                AggregateSpec::count_all("n"),
                AggregateSpec::sum("total", Expr::column("double")),
                AggregateSpec::max("peak", Expr::column("value")),
            ],
        )
        .sink("labels")
        .compile()
        .expect("valid plan");
    let mut engine = Engine::new(plan);

    // value=1 fails the filter, values 3 and 10 pass.
    engine.push(event(0, "ignored", 1)).unwrap();
    engine.push(event(10, "ignored", 3)).unwrap();
    engine.push(event(20, "ignored", 10)).unwrap();
    let closed = engine.push(event(1000, "ignored", 0)).unwrap();
    assert_eq!(closed.len(), 2);
    assert_eq!(closed[0].group[0], Value::Str("HIGH".into()));
    assert_eq!(int(&closed[0], "n"), 1);
    assert_eq!(int(&closed[0], "total"), 20);
    assert_eq!(int(&closed[0], "peak"), 10);
    assert_eq!(closed[1].group[0], Value::Str("low".into()));
    assert_eq!(int(&closed[1], "n"), 1);
    assert_eq!(int(&closed[1], "total"), 6);
    assert_eq!(int(&closed[1], "peak"), 3);
}

#[test]
fn pass_through_plan_returns_transformed_rows() {
    let plan = Plan::builder("events")
        .add_transform(
            "big",
            Expr::gt(Expr::column("value"), Expr::literal(Value::Int(2))),
        )
        .filter(Expr::column("big"))
        .sink("raw")
        .compile()
        .expect("valid non-aggregate plan");
    let mut engine = Engine::new(plan);

    assert!(engine.push(event(1, "a", 1)).unwrap().is_empty());
    let rows = engine.push(event(2, "a", 5)).unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].window_start, None);
    assert_eq!(rows[0].window_end, None);
    assert_eq!(rows[0].get("big"), Some(&Value::Bool(true)));
    assert_eq!(rows[0].get("value"), Some(&Value::Int(5)));
}

#[test]
fn execution_errors_are_typed_not_panics() {
    let plan = Plan::builder("events")
        .add_transform("bad", Expr::column("missing"))
        .window(WindowSpec::tumbling(1000))
        .aggregate(Vec::new(), vec![AggregateSpec::count_all("n")])
        .sink("v")
        .compile()
        .unwrap();
    let mut engine = Engine::new(plan);
    assert_eq!(
        engine.push(event(0, "a", 1)),
        Err(PlanError::UnknownColumn("missing".into()))
    );

    let plan = Plan::builder("events")
        .filter(Expr::column("value"))
        .window(WindowSpec::tumbling(1000))
        .aggregate(Vec::new(), vec![AggregateSpec::count_all("n")])
        .sink("v")
        .compile()
        .unwrap();
    let mut engine = Engine::new(plan);
    assert!(matches!(
        engine.push(event(0, "a", 1)),
        Err(PlanError::TypeMismatch { .. })
    ));

    let plan = Plan::builder("events")
        .window(WindowSpec::tumbling(1000))
        .aggregate(
            Vec::new(),
            vec![AggregateSpec::sum("total", Expr::column("route"))],
        )
        .sink("v")
        .compile()
        .unwrap();
    let mut engine = Engine::new(plan);
    assert!(matches!(
        engine.push(event(0, "a", 1)),
        Err(PlanError::TypeMismatch { .. })
    ));
    assert_eq!(engine.open_window_count(), 0);
}

fn fixed_events() -> Vec<Event> {
    let routes = ["a", "b", "c"];
    (0..300)
        .map(|index| {
            // A few events are deliberately far behind the watermark, so
            // determinism also covers the late-drop counter/state.
            let time = if index % 97 == 50 {
                0
            } else {
                index as i64 * 37 + (index % 5) as i64 * 3
            };
            event(time, routes[index % routes.len()], index as i64 - 50)
        })
        .collect()
}

#[test]
fn batching_does_not_change_closed_rows_or_state_bytes() {
    let events = fixed_events();

    let mut reference = Engine::new(aggregation_plan(300, 100));
    let mut reference_rows = Vec::new();
    for event in events.clone() {
        reference_rows.extend(reference.push(event).unwrap());
    }
    let reference_state = reference.snapshot_state();
    let reference_open = reference.open_window_count();

    for batch_size in [1usize, 2, 3, 5, 7, 13, 50, 299] {
        let mut engine = Engine::new(aggregation_plan(300, 100));
        let mut rows = Vec::new();
        for chunk in events.chunks(batch_size) {
            rows.extend(engine.push_batch(chunk.iter().cloned()).unwrap());
        }
        assert_eq!(rows, reference_rows, "batch size {batch_size}");
        assert_eq!(
            engine.snapshot_state(),
            reference_state,
            "batch size {batch_size}"
        );
        assert_eq!(engine.open_window_count(), reference_open);
        assert_eq!(engine.late_dropped(), reference.late_dropped());
    }
}

#[test]
fn snapshot_restore_round_trips_and_continues_identically() {
    let events = fixed_events();
    let plan = aggregation_plan(300, 100);

    let mut restored_source = Engine::new(plan.clone());
    for event in events.iter().take(120).cloned() {
        restored_source.push(event).unwrap();
    }
    let snapshot = restored_source.snapshot_state();
    let snapshot_late = restored_source.late_dropped();
    let snapshot_watermark = restored_source.watermark();
    let mut second_rows = Vec::new();
    for event in events.iter().skip(120).cloned() {
        second_rows.extend(restored_source.push(event).unwrap());
    }

    let mut restored = Engine::new(plan);
    assert!(restored.restore_state(&snapshot).is_ok());
    assert_eq!(restored.snapshot_state(), snapshot);
    assert_eq!(restored.watermark(), snapshot_watermark);
    assert_eq!(restored.late_dropped(), snapshot_late);

    let mut rows = Vec::new();
    for event in events.iter().skip(120).cloned() {
        rows.extend(restored.push(event).unwrap());
    }
    assert_eq!(rows, second_rows);
    assert_eq!(restored.snapshot_state(), restored_source.snapshot_state());
    assert_eq!(restored.late_dropped(), restored_source.late_dropped());
}

#[test]
fn empty_snapshot_restores_and_malformed_state_is_safe() {
    let plan = aggregation_plan(1000, 0);
    let empty = Engine::new(plan.clone());
    let bytes = empty.snapshot_state();
    let mut restored = Engine::new(plan.clone());
    restored.restore_state(&bytes).unwrap();
    assert_eq!(restored.snapshot_state(), bytes);

    let before = restored.snapshot_state();
    assert!(restored.restore_state(b"not a snapshot").is_err());
    assert_eq!(restored.snapshot_state(), before);
    assert!(restored.restore_state(&[]).is_err());
    let mut truncated = bytes.clone();
    truncated.pop();
    assert!(restored.restore_state(&truncated).is_err());
    assert_eq!(restored.snapshot_state(), before);
    let mut trailing = bytes;
    trailing.push(0);
    assert!(restored.restore_state(&trailing).is_err());
    assert_eq!(restored.snapshot_state(), before);
}

#[test]
fn snapshot_preserves_late_drop_count() {
    let mut engine = Engine::new(aggregation_plan(1000, 100));
    engine.push(event(1000, "a", 1)).unwrap();
    assert!(engine.push(event(500, "a", 2)).unwrap().is_empty());
    assert_eq!(engine.late_dropped(), 1);
    let snapshot = engine.snapshot_state();

    let mut restored = Engine::new(aggregation_plan(1000, 100));
    restored.restore_state(&snapshot).unwrap();
    assert_eq!(restored.late_dropped(), 1);
    assert_eq!(restored.snapshot_state(), snapshot);

    // Both engines make the same decision for the next late event.
    assert!(engine.push(event(600, "a", 3)).unwrap().is_empty());
    assert!(restored.push(event(600, "a", 3)).unwrap().is_empty());
    assert_eq!(engine.late_dropped(), restored.late_dropped());
}

#[test]
fn global_aggregate_without_group_keys() {
    let plan = Plan::builder("events")
        .tumbling(1000)
        .aggregate(
            Vec::new(),
            vec![
                AggregateSpec::count_all("n"),
                AggregateSpec::sum("total", Expr::column("value")),
            ],
        )
        .sink("all")
        .compile()
        .unwrap();
    let mut engine = Engine::new(plan);
    engine.push(event(0, "a", 1)).unwrap();
    engine.push(event(1, "b", 2)).unwrap();
    let closed = engine.push(event(1000, "c", 3)).unwrap();
    assert_eq!(closed.len(), 1);
    assert_eq!(closed[0].group, Vec::<Value>::new());
    assert_eq!(int(&closed[0], "n"), 2);
    assert_eq!(int(&closed[0], "total"), 3);
}
