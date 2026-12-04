use aggbalancer_core::{
    AckMode, BalancerConfig, Clock, Epoch, FakeClock, Member, MemberState, NodeId, Pin,
    RingDocument, Rule, RuleMatch, StreamName, TenantId, shard_for,
};

#[test]
fn ring_document_round_trips_through_json() {
    let ring = RingDocument {
        version: Epoch(7),
        shard_count: 64,
        members: vec![Member {
            id: NodeId::from("n1"),
            address: "10.0.0.11:8080".into(),
            weight: 2.0,
            state: MemberState::Active,
            incarnation: 3.into(),
        }],
        rules: vec![
            Rule {
                matcher: RuleMatch {
                    tenant: Some(TenantId::from("acme")),
                    ..RuleMatch::default()
                },
                pin: Some(Pin {
                    nodes: vec![NodeId::from("n2")],
                }),
                ..Rule::default()
            },
            Rule {
                matcher: RuleMatch {
                    tenant: Some(TenantId::from("acme")),
                    stream: Some(StreamName::from("audit")),
                    ..RuleMatch::default()
                },
                ack: Some(AckMode::Fsync),
                ..Rule::default()
            },
        ],
        overrides: [(17u32, NodeId::from("n2"))].into(),
        shard_pins: [(17u32, vec![NodeId::from("n2")])].into(),
        frozen_shards: [17u32].into(),
        balancer: BalancerConfig::default(),
    };

    let encoded = serde_json::to_string(&ring).expect("serialize");
    let decoded: RingDocument = serde_json::from_str(&encoded).expect("deserialize");
    assert_eq!(ring, decoded);
    assert!(encoded.contains("\"match\""));
    assert!(encoded.contains("\"ack\":\"fsync\""));
}

#[test]
fn shard_hash_is_stable_and_separates_fields() {
    let acme = TenantId::from("acme");
    let requests = StreamName::from("requests");
    assert_eq!(
        shard_for(&acme, &requests, 4096),
        shard_for(&acme, &requests, 4096)
    );

    // ("a", "bc") must not collide with ("ab", "c").
    let a = shard_for(&TenantId::from("a"), &StreamName::from("bc"), 4096);
    let ab = shard_for(&TenantId::from("ab"), &StreamName::from("c"), 4096);
    assert_ne!(a, ab);
}

#[test]
fn fake_clock_advances_independently() {
    let clock = FakeClock::new(1_000);
    assert_eq!(clock.wall_millis(), 1_000);
    assert_eq!(clock.monotonic_millis(), 0);

    clock.advance(250);
    assert_eq!(clock.wall_millis(), 1_250);
    assert_eq!(clock.monotonic_millis(), 250);

    clock.jump_wall(-500);
    assert_eq!(clock.wall_millis(), 750);
    assert_eq!(clock.monotonic_millis(), 250);
}
