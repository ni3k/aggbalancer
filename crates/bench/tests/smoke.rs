use std::collections::BTreeMap;

use aggbalancer_bench::{BenchConfig, run};

#[tokio::test]
async fn smoke_run_produces_all_three_sections() {
    let report = run(&BenchConfig::smoke()).await.expect("smoke run");

    for section in ["placement", "wal", "recovery"] {
        assert!(
            report.has_section(section),
            "missing section {section}: {}",
            report.render()
        );
    }

    let text = report.render();
    for required in [
        "bench name=placement ",
        "bench name=wal ",
        "bench name=recovery ",
        "elapsed_ms=",
        "records_per_sec=",
    ] {
        assert!(text.contains(required), "missing {required}:\n{text}");
    }

    // Every line is a stable key=value record, and every value is non-empty.
    let mut recovery_fields: Vec<BTreeMap<String, String>> = Vec::new();
    for line in text.lines() {
        let mut parts = line.split_whitespace();
        assert_eq!(parts.next(), Some("bench"), "bad line: {line}");
        let mut fields = BTreeMap::new();
        for part in parts {
            let (key, value) = part.split_once('=').expect("key=value");
            assert!(!key.is_empty(), "empty key in: {line}");
            assert!(!value.is_empty(), "empty value in: {line}");
            fields.insert(key.to_owned(), value.to_owned());
        }
        assert!(fields.contains_key("name"), "missing name: {line}");
        assert!(
            fields.contains_key("iterations"),
            "missing iterations: {line}"
        );
        assert!(fields.contains_key("elapsed_ms"), "missing elapsed: {line}");
        if fields.get("name").map(String::as_str) == Some("recovery") {
            recovery_fields.push(fields);
        }
    }

    assert_eq!(recovery_fields.len(), 1);
    let replayed: u64 = recovery_fields[0]["replayed_records"]
        .parse()
        .expect("replayed_records is an integer");
    assert!(replayed > 0, "recovery must replay a non-empty tail");
    assert_eq!(recovery_fields[0]["snapshot_used"], "true");
}
