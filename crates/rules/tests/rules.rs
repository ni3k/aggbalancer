use aggbalancer_core::{
    AckMode, Error, NodeId, Pin, Reserve, Rule, RuleMatch, StreamName, TenantId,
};
use aggbalancer_rules::RuleSet;
use chrono::{TimeZone, Utc};

fn members() -> Vec<NodeId> {
    vec![
        NodeId::from("n1"),
        NodeId::from("n2"),
        NodeId::from("n3"),
        NodeId::from("n4"),
    ]
}

fn tenant(name: &str) -> Option<TenantId> {
    Some(TenantId::from(name))
}

fn stream(name: &str) -> Option<StreamName> {
    Some(StreamName::from(name))
}

fn node(name: &str) -> Option<NodeId> {
    Some(NodeId::from(name))
}

fn matcher(
    tenant: Option<TenantId>,
    stream: Option<StreamName>,
    node: Option<NodeId>,
) -> RuleMatch {
    RuleMatch {
        tenant,
        stream,
        node,
    }
}

fn pin_rule(m: RuleMatch, nodes: &[&str]) -> Rule {
    Rule {
        matcher: m,
        pin: Some(Pin {
            nodes: nodes.iter().map(|id| NodeId::from(*id)).collect(),
        }),
        ..Rule::default()
    }
}

fn weight_rule(m: RuleMatch, weight: f64) -> Rule {
    Rule {
        matcher: m,
        weight: Some(weight),
        ..Rule::default()
    }
}

fn reserve_rule(m: RuleMatch, nodes: u32, from: &str, until: &str) -> Rule {
    Rule {
        matcher: m,
        reserve: Some(Reserve {
            nodes,
            from: from.into(),
            until: until.into(),
        }),
        ..Rule::default()
    }
}

#[test]
fn rejects_invalid_rules_with_index_and_field_path() {
    let cases: Vec<(Rule, &str)> = vec![
        (
            Rule::default(),
            "rules[0]: exactly one action is required, found 0",
        ),
        (
            Rule {
                ack: Some(AckMode::Fsync),
                weight: Some(1.0),
                ..Rule::default()
            },
            "rules[0]: exactly one action is required, found 2",
        ),
        (
            weight_rule(RuleMatch::default(), 0.0),
            "rules[0].weight: must be finite and positive",
        ),
        (
            weight_rule(RuleMatch::default(), -1.5),
            "rules[0].weight: must be finite and positive",
        ),
        (
            weight_rule(RuleMatch::default(), f64::NAN),
            "rules[0].weight: must be finite and positive",
        ),
        (
            weight_rule(RuleMatch::default(), f64::INFINITY),
            "rules[0].weight: must be finite and positive",
        ),
        (
            pin_rule(RuleMatch::default(), &[]),
            "rules[0].pin.nodes: must not be empty",
        ),
        (
            pin_rule(RuleMatch::default(), &["n1", "n1"]),
            "rules[0].pin.nodes: duplicate node \"n1\"",
        ),
        (
            pin_rule(RuleMatch::default(), &["n9"]),
            "rules[0].pin.nodes: unknown member \"n9\"",
        ),
        (
            weight_rule(matcher(None, None, node("n9")), 2.0),
            "rules[0].match.node: unknown member \"n9\"",
        ),
        (
            pin_rule(matcher(None, None, node("n9")), &["n1"]),
            "rules[0].match.node: unknown member \"n9\"",
        ),
        (
            reserve_rule(
                RuleMatch::default(),
                0,
                "2027-01-10T00:00:00Z",
                "2027-01-12T00:00:00Z",
            ),
            "rules[0].reserve.nodes: must be positive",
        ),
        (
            reserve_rule(
                RuleMatch::default(),
                2,
                "2027-01-12T00:00:00Z",
                "2027-01-10T00:00:00Z",
            ),
            "rules[0].reserve: from must be before until",
        ),
        (
            reserve_rule(
                RuleMatch::default(),
                2,
                "2027-01-12T00:00:00Z",
                "2027-01-12T00:00:00Z",
            ),
            "rules[0].reserve: from must be before until",
        ),
        (
            reserve_rule(
                RuleMatch::default(),
                2,
                "not-a-timestamp",
                "2027-01-12T00:00:00Z",
            ),
            "rules[0].reserve.from: invalid RFC 3339 timestamp",
        ),
    ];

    for (rule, expected) in cases {
        let error = RuleSet::compile(&[rule], &members()).expect_err("must reject");
        let message = error.to_string();
        assert!(
            message.contains(expected),
            "expected {expected:?} in {message:?}"
        );
        assert!(matches!(error, Error::Rule(_)));
    }
}

#[test]
fn rejects_conflicting_duplicate_matches() {
    let duplicate = Rule {
        matcher: matcher(tenant("acme"), None, None),
        ack: Some(AckMode::Upload),
        ..Rule::default()
    };
    let conflicting = Rule {
        matcher: matcher(tenant("acme"), None, None),
        ack: Some(AckMode::Fsync),
        ..Rule::default()
    };

    let error = RuleSet::compile(&[duplicate, conflicting], &members()).expect_err("conflict");
    let message = error.to_string();
    assert!(
        message.contains("rules[1]: conflicts with rules[0]"),
        "{message}"
    );
    assert!(message.contains("identical match"), "{message}");

    // An identical match with the *same* action is not a conflict.
    let same = Rule {
        matcher: matcher(tenant("acme"), None, None),
        ack: Some(AckMode::Upload),
        ..Rule::default()
    };
    RuleSet::compile(&[same.clone(), same], &members()).expect("duplicate identical action");
}

#[test]
fn rejected_rules_leave_input_and_existing_set_untouched() {
    let good = vec![
        pin_rule(matcher(tenant("acme"), None, None), &["n1", "n2"]),
        weight_rule(matcher(None, None, node("n3")), 2.5),
    ];
    let set = RuleSet::compile(&good, &members()).expect("valid");

    let bad = vec![Rule {
        matcher: matcher(tenant("acme"), None, None),
        weight: Some(0.0),
        ..Rule::default()
    }];
    let before = bad.clone();
    let error = RuleSet::compile(&bad, &members()).expect_err("invalid");
    assert!(error.to_string().contains("must be finite and positive"));
    assert_eq!(bad, before, "rejected compile must not mutate its input");

    // The previously compiled set still resolves as before.
    assert_eq!(
        set.pinned_nodes(&TenantId::from("acme"))
            .expect("pin")
            .len(),
        2
    );
    assert_eq!(set.effective_weight(&NodeId::from("n3")), Some(2.5));
}

#[test]
fn all_five_actions_resolve() {
    let rules = vec![
        pin_rule(matcher(tenant("acme"), None, None), &["n1", "n2"]),
        Rule {
            matcher: matcher(tenant("acme"), stream("audit"), None),
            ack: Some(AckMode::Fsync),
            ..Rule::default()
        },
        weight_rule(matcher(None, None, node("n3")), 2.5),
        Rule {
            matcher: matcher(tenant("globex"), None, None),
            autobalance: Some(false),
            ..Rule::default()
        },
        reserve_rule(
            matcher(tenant("initech"), None, None),
            4,
            "2027-01-10T00:00:00Z",
            "2027-01-12T00:00:00Z",
        ),
    ];
    let set = RuleSet::compile(&rules, &members()).expect("valid");

    let acme = TenantId::from("acme");
    let pinned: Vec<_> = set
        .pinned_nodes(&acme)
        .expect("pin")
        .iter()
        .map(|node| node.0.as_str())
        .collect();
    assert_eq!(pinned, ["n1", "n2"]);

    assert_eq!(
        set.ack_mode(&acme, &StreamName::from("audit")),
        AckMode::Fsync
    );
    assert_eq!(
        set.ack_mode(&acme, &StreamName::from("requests")),
        AckMode::Upload
    );

    assert_eq!(set.effective_weight(&NodeId::from("n3")), Some(2.5));
    assert_eq!(set.effective_weight(&NodeId::from("n1")), None);

    assert!(!set.is_autobalanceable(&TenantId::from("globex")));
    assert!(set.is_autobalanceable(&acme));

    let at: chrono::DateTime<Utc> = Utc.with_ymd_and_hms(2027, 1, 11, 0, 0, 0).unwrap();
    let active = set.active_reserves(at);
    assert_eq!(active.len(), 1);
    assert_eq!(active[0].tenant, Some(TenantId::from("initech")));
    assert_eq!(active[0].nodes, 4);
    assert_eq!(active[0].from_raw, "2027-01-10T00:00:00Z");
    assert_eq!(set.reserved_nodes(at), 4);

    let before: chrono::DateTime<Utc> = Utc.with_ymd_and_hms(2027, 1, 9, 0, 0, 0).unwrap();
    let after: chrono::DateTime<Utc> = Utc.with_ymd_and_hms(2027, 1, 12, 0, 0, 0).unwrap();
    assert!(set.active_reserves(before).is_empty());
    assert!(set.active_reserves(after).is_empty(), "until is exclusive");
}

#[test]
fn most_specific_rule_wins_and_pins_can_be_stream_specific() {
    // A pin and an ack on the *same* match would be a conflict, so use a
    // different tenant to exercise ack precedence independently.
    let rules = vec![
        pin_rule(matcher(tenant("acme"), None, None), &["n1", "n2"]),
        pin_rule(
            matcher(tenant("acme"), stream("audit"), None),
            &["n3", "n4"],
        ),
        Rule {
            matcher: matcher(tenant("globex"), None, None),
            ack: Some(AckMode::Upload),
            ..Rule::default()
        },
        Rule {
            matcher: matcher(tenant("globex"), stream("audit"), None),
            ack: Some(AckMode::Fsync),
            ..Rule::default()
        },
    ];
    let set = RuleSet::compile(&rules, &members()).expect("valid");
    let acme = TenantId::from("acme");
    let globex = TenantId::from("globex");

    let tenant_pin: Vec<_> = set
        .pinned_nodes(&acme)
        .expect("tenant pin")
        .iter()
        .map(|node| node.0.as_str())
        .collect();
    assert_eq!(tenant_pin, ["n1", "n2"]);

    let audit_pin: Vec<_> = set
        .pinned_nodes_for(&acme, &StreamName::from("audit"))
        .expect("stream pin")
        .iter()
        .map(|node| node.0.as_str())
        .collect();
    assert_eq!(audit_pin, ["n3", "n4"]);

    assert_eq!(
        set.ack_mode(&globex, &StreamName::from("audit")),
        AckMode::Fsync
    );
    assert_eq!(
        set.ack_mode(&globex, &StreamName::from("requests")),
        AckMode::Upload
    );
}

#[test]
fn valid_rules_round_trip_through_json() {
    let rules = vec![
        pin_rule(matcher(tenant("acme"), None, None), &["n1", "n2"]),
        Rule {
            matcher: matcher(tenant("acme"), stream("audit"), None),
            ack: Some(AckMode::Fsync),
            ..Rule::default()
        },
        weight_rule(matcher(None, None, node("n3")), 2.0),
        Rule {
            matcher: matcher(tenant("globex"), None, None),
            autobalance: Some(false),
            ..Rule::default()
        },
        reserve_rule(
            matcher(tenant("initech"), None, None),
            4,
            "2027-01-10T00:00:00Z",
            "2027-01-12T00:00:00Z",
        ),
    ];

    let encoded = serde_json::to_string(&rules).expect("serialize");
    assert!(encoded.contains("\"match\""));
    let decoded: Vec<Rule> = serde_json::from_str(&encoded).expect("deserialize");
    assert_eq!(decoded, rules);

    let set = RuleSet::compile(&decoded, &members()).expect("valid after round trip");
    assert_eq!(set.len(), rules.len());
    assert_eq!(set.effective_weight(&NodeId::from("n3")), Some(2.0));
    assert_eq!(
        set.ack_mode(&TenantId::from("acme"), &StreamName::from("audit")),
        AckMode::Fsync
    );

    // The compiled set can be serialized back through its original rules.
    let reencoded = serde_json::to_string(set.rules()).expect("serialize compiled rules");
    assert_eq!(reencoded, encoded);
}
