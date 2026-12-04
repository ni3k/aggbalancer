//! Integration tests for the operator CLI, using the in-memory object store.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use aggbalancer_coord::{RING_HISTORY_PREFIX, RING_KEY, RingStore};
use aggbalancer_core::{
    AckMode, Epoch, Error as CoreError, Member, MemberState, NodeId, ObjectStore, Placement,
    RingDocument, Rule, RuleMatch, TenantId,
};
use aggbalancer_objstore::MemoryStore;
use aggbalancer_placement::RendezvousPlacement;
use aggbalancerctl::{
    node_drain, node_drain_with_placement, ring_show, rules_apply, run, shard_move,
};

static NEXT_FILE: AtomicU64 = AtomicU64::new(0);

struct TempFile {
    path: PathBuf,
}

impl TempFile {
    fn new(contents: &str, extension: &str) -> Self {
        let path = std::env::temp_dir().join(format!(
            "aggbalancerctl-test-{}-{}.{}",
            std::process::id(),
            NEXT_FILE.fetch_add(1, Ordering::Relaxed),
            extension
        ));
        std::fs::write(&path, contents).expect("write temporary rules file");
        Self { path }
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TempFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

fn make_member(id: &str, state: MemberState) -> Member {
    Member {
        id: NodeId::from(id),
        address: "10.0.0.1:8080".to_owned(),
        weight: 1.0,
        state,
        incarnation: Default::default(),
    }
}

fn active(id: &str) -> Member {
    make_member(id, MemberState::Active)
}

fn store_ref(store: &Arc<MemoryStore>) -> Arc<dyn ObjectStore> {
    store.clone()
}

async fn seed(store: &Arc<MemoryStore>, shard_count: u32, members: Vec<Member>) {
    let mut document = RingDocument::new(shard_count);
    document.members = members;
    RingStore::new(store_ref(store))
        .create(document)
        .await
        .expect("seed ring");
}

async fn load(store: &Arc<MemoryStore>) -> RingDocument {
    RingStore::new(store_ref(store))
        .load()
        .await
        .expect("load ring")
        .expect("ring exists")
        .document
}

async fn ring_bytes(store: &Arc<MemoryStore>) -> Vec<u8> {
    store
        .get(RING_KEY)
        .await
        .expect("get ring")
        .expect("ring exists")
        .data
}

async fn history_versions(store: &Arc<MemoryStore>) -> Vec<u64> {
    let mut versions: Vec<u64> = store
        .list(RING_HISTORY_PREFIX)
        .await
        .expect("list history")
        .iter()
        .filter_map(|meta| meta.key.strip_prefix(RING_HISTORY_PREFIX))
        .filter_map(|version| version.parse().ok())
        .collect();
    versions.sort_unstable();
    versions
}

fn count_owned(document: &RingDocument, node: &NodeId) -> usize {
    RendezvousPlacement::new()
        .assign(document)
        .expect("placement")
        .iter()
        .filter(|assigned| *assigned == node)
        .count()
}

#[tokio::test]
async fn rules_apply_accepts_yaml_and_json_and_replaces_rules() {
    let store = Arc::new(MemoryStore::new());
    seed(&store, 8, vec![active("n1"), active("n2")]).await;

    let yaml = "\
rules:
  - match: {tenant: acme}
    pin: {nodes: [n1, n2]}
  - match: {node: n1}
    weight: 2.0
balancer:
  max_moves_per_minute: 5
  shard_cooldown_secs: 30
  imbalance_tolerance: 0.1
";
    let file = TempFile::new(yaml, "yaml");
    let output = rules_apply(store_ref(&store), false, file.path())
        .await
        .expect("apply yaml");
    assert!(output.contains("ring version: 0 -> 1"), "{output}");

    let document = load(&store).await;
    assert_eq!(document.version, Epoch(1));
    assert_eq!(document.rules.len(), 2);
    assert_eq!(document.rules[1].weight, Some(2.0));
    assert_eq!(document.balancer.max_moves_per_minute, 5);
    assert_eq!(document.balancer.shard_cooldown_secs, 30);
    assert!((document.balancer.imbalance_tolerance - 0.1).abs() < 1e-12);

    // A bare JSON array replaces the rules but leaves the previously supplied
    // balancer configuration alone.
    let json = r#"[{"match":{"tenant":"globex"},"autobalance":false}]"#;
    let file = TempFile::new(json, "json");
    let output = rules_apply(store_ref(&store), false, file.path())
        .await
        .expect("apply json");
    assert!(output.contains("ring version: 1 -> 2"), "{output}");

    let document = load(&store).await;
    assert_eq!(document.version, Epoch(2));
    assert_eq!(document.rules.len(), 1);
    assert_eq!(document.rules[0].autobalance, Some(false));
    assert_eq!(document.balancer.max_moves_per_minute, 5);
    assert_eq!(history_versions(&store).await, vec![0, 1]);
}

#[tokio::test]
async fn invalid_rules_exit_nonzero_and_leave_ring_byte_identical() {
    let cases = [
        (
            "two actions",
            "\
- match: {tenant: acme}
  pin: {nodes: [n1]}
  ack: fsync
",
            "exactly one action",
        ),
        (
            "bad weight",
            "\
- match: {node: n1}
  weight: 0.0
",
            "rules[0].weight",
        ),
        (
            "unknown node",
            "\
- match: {node: n9}
  weight: 2.0
",
            "rules[0].match.node",
        ),
        (
            "bad reserve timestamp",
            "\
- match: {tenant: acme}
  reserve:
    nodes: 2
    from: \"not-a-timestamp\"
    until: \"2027-01-12T00:00:00Z\"
",
            "rules[0].reserve.from",
        ),
    ];

    for (name, rules, needle) in cases {
        let store = Arc::new(MemoryStore::new());
        seed(&store, 8, vec![active("n1"), active("n2")]).await;
        let before = ring_bytes(&store).await;
        let history_before = history_versions(&store).await;

        let file = TempFile::new(rules, "yaml");
        let error = rules_apply(store_ref(&store), false, file.path())
            .await
            .unwrap_err();

        assert_eq!(error.exit_code(), 1, "{name}");
        let message = error.to_string();
        assert!(message.contains("rules[0]"), "{name}: {message}");
        assert!(message.contains(needle), "{name}: {message}");
        assert_eq!(ring_bytes(&store).await, before, "{name}: ring changed");
        assert_eq!(load(&store).await.version, Epoch(0), "{name}");
        assert_eq!(
            history_versions(&store).await,
            history_before,
            "{name}: history changed"
        );
    }
}

#[tokio::test]
async fn shard_move_updates_override_and_rejects_bad_targets() {
    let store = Arc::new(MemoryStore::new());
    seed(
        &store,
        8,
        vec![
            active("n1"),
            active("n2"),
            make_member("n3", MemberState::Draining),
        ],
    )
    .await;

    let output = shard_move(store_ref(&store), false, 3, NodeId::from("n2"))
        .await
        .expect("move shard");
    assert!(output.contains("ring version: 0 -> 1"), "{output}");

    let document = load(&store).await;
    assert_eq!(document.version, Epoch(1));
    assert_eq!(document.overrides.get(&3), Some(&NodeId::from("n2")));

    let before = ring_bytes(&store).await;
    let rejected = [
        (8, "n2", "out of range"),
        (0, "n9", "unknown member"),
        (0, "n3", "draining"),
    ];
    for (shard, node, needle) in rejected {
        let error = shard_move(store_ref(&store), false, shard, NodeId::from(node))
            .await
            .unwrap_err();
        assert_eq!(error.exit_code(), 1);
        assert!(
            error.to_string().contains(needle),
            "shard {shard} node {node}: {error}"
        );
        assert_eq!(ring_bytes(&store).await, before);
        assert_eq!(load(&store).await.version, Epoch(1));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_shard_moves_keep_contiguous_versions() {
    let store = Arc::new(MemoryStore::new());
    seed(&store, 16, vec![active("n1"), active("n2"), active("n3")]).await;

    let (first, second) = tokio::join!(
        shard_move(store_ref(&store), false, 1, NodeId::from("n2")),
        shard_move(store_ref(&store), false, 2, NodeId::from("n3")),
    );
    let first = first.expect("first move");
    let second = second.expect("second move");

    let mut versions = [&first, &second]
        .iter()
        .flat_map(|output| output.lines())
        .filter_map(|line| line.strip_prefix("ring version: "))
        .map(ToOwned::to_owned)
        .collect::<Vec<_>>();
    versions.sort();
    assert_eq!(versions, vec!["0 -> 1", "1 -> 2"]);

    let document = load(&store).await;
    assert_eq!(document.version, Epoch(2));
    assert_eq!(document.overrides.get(&1), Some(&NodeId::from("n2")));
    assert_eq!(document.overrides.get(&2), Some(&NodeId::from("n3")));
    assert_eq!(history_versions(&store).await, vec![0, 1]);
}

#[tokio::test]
async fn node_drain_sets_draining_and_completes_when_zero_shards() {
    let store = Arc::new(MemoryStore::new());
    seed(&store, 64, vec![active("n1"), active("n2")]).await;

    let before = load(&store).await;
    let owned_before = count_owned(&before, &NodeId::from("n1"));
    assert!(owned_before > 0);

    let output = node_drain(store_ref(&store), false, NodeId::from("n1"), 1_000)
        .await
        .expect("drain node");
    assert!(output.contains("ring version: 0 -> 1"), "{output}");
    assert!(output.contains("owns 0 shards"), "{output}");

    let document = load(&store).await;
    assert_eq!(document.version, Epoch(1));
    assert_eq!(
        document.member(&NodeId::from("n1")).unwrap().state,
        MemberState::Draining
    );
    assert_eq!(
        document.member(&NodeId::from("n2")).unwrap().state,
        MemberState::Active
    );
    assert_eq!(count_owned(&document, &NodeId::from("n1")), 0);
}

struct StuckPlacement {
    node: NodeId,
}

impl Placement for StuckPlacement {
    fn assign(&self, ring: &RingDocument) -> Result<Vec<NodeId>, CoreError> {
        Ok(vec![self.node.clone(); ring.shard_count as usize])
    }
}

#[tokio::test]
async fn node_drain_timeout_reports_remaining_shards() {
    let store = Arc::new(MemoryStore::new());
    seed(&store, 8, vec![active("n1"), active("n2")]).await;

    let stuck = StuckPlacement {
        node: NodeId::from("n1"),
    };
    let error = node_drain_with_placement(store_ref(&store), false, NodeId::from("n1"), 20, &stuck)
        .await
        .unwrap_err();

    assert_eq!(error.exit_code(), 1);
    let message = error.to_string();
    assert!(message.contains("still owns 8 shard(s)"), "{message}");
    assert!(message.contains("after 20 ms"), "{message}");
    assert!(message.contains("ring version: 0 -> 1"), "{message}");

    let document = load(&store).await;
    assert_eq!(document.version, Epoch(1));
    assert_eq!(
        document.member(&NodeId::from("n1")).unwrap().state,
        MemberState::Draining
    );
}

#[tokio::test]
async fn ring_show_is_deterministic_and_ordered() {
    let store = Arc::new(MemoryStore::new());
    let mut document = RingDocument::new(8);
    document.version = Epoch(3);
    document.members = vec![active("n2"), active("n1")];
    document.rules = vec![Rule {
        matcher: RuleMatch {
            tenant: Some(TenantId::from("acme")),
            ..RuleMatch::default()
        },
        ack: Some(AckMode::Fsync),
        ..Rule::default()
    }];
    document.overrides.insert(3, NodeId::from("n2"));
    document
        .shard_pins
        .insert(1, vec![NodeId::from("n2"), NodeId::from("n1")]);
    document.balancer.max_moves_per_minute = 9;
    RingStore::new(store_ref(&store))
        .create(document)
        .await
        .expect("seed ring");

    let first = ring_show(store_ref(&store), false)
        .await
        .expect("show ring");
    let second = ring_show(store_ref(&store), false)
        .await
        .expect("show ring again");
    assert_eq!(first, second);

    let value: serde_json::Value = serde_json::from_str(&first).expect("pretty JSON");
    assert_eq!(value["version"], serde_json::json!(3));
    assert_eq!(value["shard_count"], serde_json::json!(8));
    assert_eq!(value["members"][0]["id"], serde_json::json!("n1"));
    assert_eq!(value["members"][1]["id"], serde_json::json!("n2"));
    assert_eq!(value["rules"][0]["ack"], serde_json::json!("fsync"));
    assert_eq!(value["overrides"]["3"], serde_json::json!("n2"));
    assert_eq!(value["shard_pins"]["1"], serde_json::json!(["n1", "n2"]));
    assert_eq!(
        value["balancer"]["max_moves_per_minute"],
        serde_json::json!(9)
    );
}

#[tokio::test]
async fn usage_errors_exit_2_and_help_exits_0() {
    let cases: Vec<Vec<String>> = vec![
        vec![],
        vec!["--store".to_owned()],
        vec![
            "--store".to_owned(),
            "floppy".to_owned(),
            "ring".to_owned(),
            "show".to_owned(),
        ],
        vec!["wat".to_owned()],
        vec!["rules".to_owned()],
        vec!["rules".to_owned(), "apply".to_owned()],
        vec!["ring".to_owned()],
        vec!["ring".to_owned(), "show".to_owned(), "extra".to_owned()],
        vec!["shard".to_owned(), "move".to_owned(), "n1".to_owned()],
        vec![
            "shard".to_owned(),
            "move".to_owned(),
            "abc".to_owned(),
            "n1".to_owned(),
        ],
        vec!["shard".to_owned(), "move".to_owned(), "1".to_owned()],
        vec!["node".to_owned(), "drain".to_owned()],
        vec![
            "node".to_owned(),
            "drain".to_owned(),
            "n1".to_owned(),
            "--timeout-ms".to_owned(),
            "soon".to_owned(),
        ],
    ];

    for args in cases {
        let outcome = run(&args).await;
        assert_eq!(
            outcome.code, 2,
            "args {args:?}: stdout={} stderr={}",
            outcome.stdout, outcome.stderr
        );
        assert!(outcome.stdout.is_empty(), "{args:?}");
        assert!(!outcome.stderr.is_empty(), "{args:?}");
    }

    let help = run(&["--help".to_owned()]).await;
    assert_eq!(help.code, 0);
    assert!(help.stdout.contains("Usage:"));

    let version = run(&["--version".to_owned()]).await;
    assert_eq!(version.code, 0);
    assert!(version.stdout.contains("aggbalancerctl"));
}

#[tokio::test]
async fn memory_store_starts_empty_and_init_bootstraps() {
    let missing = run(&[
        "--store".to_owned(),
        "memory".to_owned(),
        "ring".to_owned(),
        "show".to_owned(),
    ])
    .await;
    assert_eq!(missing.code, 1);
    assert!(missing.stderr.contains("not found"), "{}", missing.stderr);
    assert!(missing.stderr.contains("--init"), "{}", missing.stderr);

    let initialized = run(&[
        "--store".to_owned(),
        "memory".to_owned(),
        "--init".to_owned(),
        "ring".to_owned(),
        "show".to_owned(),
    ])
    .await;
    assert_eq!(initialized.code, 0, "{}", initialized.stderr);
    let value: serde_json::Value = serde_json::from_str(&initialized.stdout).expect("pretty JSON");
    assert_eq!(value["version"], serde_json::json!(0));

    let rules = TempFile::new("- match: {tenant: acme}\n  ack: fsync\n", "yaml");
    let applied = run(&[
        "--store".to_owned(),
        "memory".to_owned(),
        "--init".to_owned(),
        "rules".to_owned(),
        "apply".to_owned(),
        rules.path().display().to_string(),
    ])
    .await;
    assert_eq!(applied.code, 0, "{}", applied.stderr);
    assert!(applied.stdout.contains("ring version: 0 -> 1"));
}
