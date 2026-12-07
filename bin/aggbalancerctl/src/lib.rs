//! Operator CLI for aggbalancer.
//!
//! The command layer is in this library so it can be exercised with an
//! in-memory object store. `main.rs` is only argument collection, output and
//! exit-code plumbing.
//!
//! All writes go through [`aggbalancer_coord::RingStore`], which implements the
//! compare-and-swap protocol from `docs/formats/ring-document.md`. A failed
//! validation therefore never reaches the object store.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use aggbalancer_coord::{CoordError, RING_KEY, RingStore};
use aggbalancer_core::{
    BalancerConfig, Epoch, Member, MemberState, NodeId, ObjectStore, Placement, RingDocument, Rule,
    ShardId,
};
use aggbalancer_objstore::{LocalStore, MemoryStore};
use aggbalancer_placement::RendezvousPlacement;
use aggbalancer_rules::RuleSet;
use serde::{Deserialize, Serialize};

mod nodes;
pub use nodes::{
    MAX_JOIN_LEASE_AGE_MS, NodeAddOutcome, NodeRemoveOutcome, node_add, node_add_with_options,
    node_remove, node_remove_with_options,
};

/// Default store used when `--store` is omitted. Documented in the help text.
pub const DEFAULT_STORE: &str = "local:./aggbalancer-data";

/// How long `node drain` waits for placement to show zero shards by default.
pub const DEFAULT_DRAIN_TIMEOUT_MS: u64 = 30_000;

/// How often `node drain` re-reads the ring and recomputes placement.
pub const DRAIN_POLL_INTERVAL_MS: u64 = 50;

/// A user-facing error, split by the process exit code it should produce.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum CliError {
    /// Bad command line or bad option value. Exit code 2.
    #[error("{0}")]
    Usage(String),
    /// I/O, object-store, validation or placement failure. Exit code 1.
    #[error("{0}")]
    Operation(String),
}

impl CliError {
    /// Process exit code for this error.
    #[must_use]
    pub fn exit_code(&self) -> i32 {
        match self {
            Self::Usage(_) => 2,
            Self::Operation(_) => 1,
        }
    }

    fn usage(message: impl Into<String>) -> Self {
        Self::Usage(message.into())
    }

    fn operation(message: impl Into<String>) -> Self {
        Self::Operation(message.into())
    }
}

/// Result of one CLI invocation, ready to be written by `main`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RunOutcome {
    pub code: i32,
    pub stdout: String,
    pub stderr: String,
}

impl RunOutcome {
    fn success(stdout: impl Into<String>) -> Self {
        Self {
            code: 0,
            stdout: stdout.into(),
            stderr: String::new(),
        }
    }

    fn failure(error: &CliError) -> Self {
        Self {
            code: error.exit_code(),
            stdout: String::new(),
            stderr: render_error(error),
        }
    }
}

/// Parsed subcommand.
#[derive(Clone, Debug, PartialEq)]
pub enum Command {
    Help,
    Version,
    RulesApply {
        file: PathBuf,
    },
    RingShow,
    ShardMove {
        shard: ShardId,
        node: NodeId,
    },
    NodeDrain {
        node: NodeId,
        timeout_ms: u64,
    },
    NodeAdd {
        node: NodeId,
        address: String,
        weight: f64,
        force: bool,
    },
    NodeRemove {
        node: NodeId,
    },
}

/// A fully parsed invocation, before opening the object store.
#[derive(Clone, Debug, PartialEq)]
pub struct Invocation {
    pub store: String,
    pub init: bool,
    pub command: Command,
}

/// Parses arguments (without the program name).
///
/// Global options (`--store`, `--init`, `--help`, `--version`) may appear
/// before or after the subcommand. Command-specific options are parsed by the
/// relevant subcommand.
pub fn parse_args(args: &[String]) -> Result<Invocation, CliError> {
    if args.is_empty() {
        return Err(CliError::usage("missing command"));
    }

    if args.iter().any(|arg| arg == "--help" || arg == "-h") {
        return Ok(Invocation {
            store: DEFAULT_STORE.to_owned(),
            init: false,
            command: Command::Help,
        });
    }

    if args.len() == 1 && (args[0] == "--version" || args[0] == "-V") {
        return Ok(Invocation {
            store: DEFAULT_STORE.to_owned(),
            init: false,
            command: Command::Version,
        });
    }

    let (store, init, rest) = extract_globals(args)?;
    parse_store_spec(&store)?;
    let command = parse_command(&rest)?;

    Ok(Invocation {
        store,
        init,
        command,
    })
}

fn extract_globals(args: &[String]) -> Result<(String, bool, Vec<String>), CliError> {
    let mut store = DEFAULT_STORE.to_owned();
    let mut init = false;
    let mut rest = Vec::new();
    let mut index = 0;

    while index < args.len() {
        let arg = &args[index];
        if arg == "--store" {
            index += 1;
            let value = args
                .get(index)
                .ok_or_else(|| CliError::usage("--store requires a value"))?;
            store = value.clone();
        } else if let Some(value) = arg.strip_prefix("--store=") {
            if value.is_empty() {
                return Err(CliError::usage("--store requires a value"));
            }
            store = value.to_owned();
        } else if arg == "--init" {
            init = true;
        } else {
            rest.push(arg.clone());
        }
        index += 1;
    }

    Ok((store, init, rest))
}

fn parse_command(rest: &[String]) -> Result<Command, CliError> {
    let Some(name) = rest.first() else {
        return Err(CliError::usage("missing command"));
    };

    match name.as_str() {
        "rules" => {
            if rest.get(1).map(String::as_str) != Some("apply") {
                return Err(CliError::usage("expected `rules apply <file>`"));
            }
            if rest.len() != 3 {
                return Err(CliError::usage("expected `rules apply <file>`"));
            }
            Ok(Command::RulesApply {
                file: PathBuf::from(&rest[2]),
            })
        }
        "ring" => {
            if rest.get(1).map(String::as_str) != Some("show") || rest.len() != 2 {
                return Err(CliError::usage("expected `ring show`"));
            }
            Ok(Command::RingShow)
        }
        "shard" => {
            if rest.get(1).map(String::as_str) != Some("move") {
                return Err(CliError::usage("expected `shard move <shard> <node>`"));
            }
            if rest.len() != 4 {
                return Err(CliError::usage("expected `shard move <shard> <node>`"));
            }
            let shard = rest[2]
                .parse::<ShardId>()
                .map_err(|_| CliError::usage(format!("invalid shard id `{}`", rest[2])))?;
            Ok(Command::ShardMove {
                shard,
                node: NodeId::from(rest[3].clone()),
            })
        }
        "node" => match rest.get(1).map(String::as_str) {
            Some("drain") => {
                let Some(node) = rest.get(2) else {
                    return Err(CliError::usage(
                        "expected `node drain <node> [--timeout-ms N]`",
                    ));
                };
                let timeout_ms = parse_timeout(&rest[3..])?;
                Ok(Command::NodeDrain {
                    node: NodeId::from(node.clone()),
                    timeout_ms,
                })
            }
            Some("add") => {
                let Some(node) = rest.get(2) else {
                    return Err(CliError::usage(
                        "expected `node add <node> <address> [--weight W] [--force]`",
                    ));
                };
                let Some(address) = rest.get(3) else {
                    return Err(CliError::usage(
                        "expected `node add <node> <address> [--weight W] [--force]`",
                    ));
                };
                let (weight, force) = parse_node_add_options(&rest[4..])?;
                Ok(Command::NodeAdd {
                    node: NodeId::from(node.clone()),
                    address: address.clone(),
                    weight,
                    force,
                })
            }
            Some("remove") => {
                if rest.len() != 3 {
                    return Err(CliError::usage("expected `node remove <node>`"));
                }
                Ok(Command::NodeRemove {
                    node: NodeId::from(rest[2].clone()),
                })
            }
            _ => Err(CliError::usage(
                "expected `node drain|add|remove ...`; run `aggbalancerctl --help`",
            )),
        },
        other => Err(CliError::usage(format!("unknown command `{other}`"))),
    }
}

fn parse_timeout(tokens: &[String]) -> Result<u64, CliError> {
    let mut timeout_ms = DEFAULT_DRAIN_TIMEOUT_MS;
    let mut index = 0;

    while index < tokens.len() {
        let token = &tokens[index];
        if token == "--timeout-ms" {
            index += 1;
            let value = tokens
                .get(index)
                .ok_or_else(|| CliError::usage("--timeout-ms requires a value"))?;
            timeout_ms = parse_timeout_value(value)?;
        } else if let Some(value) = token.strip_prefix("--timeout-ms=") {
            timeout_ms = parse_timeout_value(value)?;
        } else {
            return Err(CliError::usage(format!(
                "unexpected argument `{token}` for `node drain`"
            )));
        }
        index += 1;
    }

    Ok(timeout_ms)
}

fn parse_timeout_value(value: &str) -> Result<u64, CliError> {
    value
        .parse::<u64>()
        .map_err(|_| CliError::usage(format!("invalid timeout `{value}`; expected milliseconds")))
}

fn parse_node_add_options(tokens: &[String]) -> Result<(f64, bool), CliError> {
    let mut weight = 1.0;
    let mut force = false;
    let mut index = 0;

    while index < tokens.len() {
        let token = &tokens[index];
        if token == "--weight" {
            index += 1;
            let value = tokens
                .get(index)
                .ok_or_else(|| CliError::usage("--weight requires a value"))?;
            weight = parse_weight_value(value)?;
        } else if let Some(value) = token.strip_prefix("--weight=") {
            weight = parse_weight_value(value)?;
        } else if token == "--force" {
            force = true;
        } else {
            return Err(CliError::usage(format!(
                "unexpected argument `{token}` for `node add`"
            )));
        }
        index += 1;
    }

    Ok((weight, force))
}

fn parse_weight_value(value: &str) -> Result<f64, CliError> {
    let weight = value
        .parse::<f64>()
        .map_err(|_| CliError::usage(format!("invalid weight `{value}`; expected a number")))?;
    if !weight.is_finite() || weight <= 0.0 {
        return Err(CliError::usage(format!(
            "invalid weight `{value}`; must be finite and positive"
        )));
    }
    Ok(weight)
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum StoreSpec {
    Local(PathBuf),
    Memory,
}

fn parse_store_spec(spec: &str) -> Result<StoreSpec, CliError> {
    if spec == "memory" {
        return Ok(StoreSpec::Memory);
    }
    if let Some(path) = spec.strip_prefix("local:") {
        if path.is_empty() {
            return Err(CliError::usage(
                "`local:` store requires a directory path, e.g. `local:./aggbalancer-data`",
            ));
        }
        return Ok(StoreSpec::Local(PathBuf::from(path)));
    }
    Err(CliError::usage(format!(
        "invalid store `{spec}`; expected `local:<path>` or `memory`"
    )))
}

/// Opens the object store named by `--store`.
pub fn open_store(spec: &str) -> Result<Arc<dyn ObjectStore>, CliError> {
    match parse_store_spec(spec)? {
        StoreSpec::Memory => Ok(Arc::new(MemoryStore::new())),
        StoreSpec::Local(path) => {
            let store = LocalStore::open(&path).map_err(|error| {
                CliError::operation(format!("opening {}: {error}", path.display()))
            })?;
            Ok(Arc::new(store))
        }
    }
}

/// Runs one parsed invocation against an already-open store.
pub async fn execute(
    invocation: &Invocation,
    store: Arc<dyn ObjectStore>,
) -> Result<String, CliError> {
    match &invocation.command {
        Command::Help => Ok(help_text()),
        Command::Version => Ok(version_text()),
        Command::RulesApply { file } => rules_apply(store, invocation.init, file).await,
        Command::RingShow => ring_show(store, invocation.init).await,
        Command::ShardMove { shard, node } => {
            shard_move(store, invocation.init, *shard, node.clone()).await
        }
        Command::NodeDrain { node, timeout_ms } => {
            node_drain(store, invocation.init, node.clone(), *timeout_ms).await
        }
        Command::NodeAdd {
            node,
            address,
            weight,
            force,
        } => {
            node_add(
                store,
                invocation.init,
                node.clone(),
                address.clone(),
                *weight,
                *force,
            )
            .await
        }
        Command::NodeRemove { node } => node_remove(store, invocation.init, node.clone()).await,
    }
}

/// Full CLI entry point: parse, open the store, execute and render output.
pub async fn run(args: &[String]) -> RunOutcome {
    let invocation = match parse_args(args) {
        Ok(invocation) => invocation,
        Err(error) => return RunOutcome::failure(&error),
    };

    match invocation.command {
        Command::Help => return RunOutcome::success(help_text()),
        Command::Version => return RunOutcome::success(version_text()),
        _ => {}
    }

    let store = match open_store(&invocation.store) {
        Ok(store) => store,
        Err(error) => return RunOutcome::failure(&error),
    };

    match execute(&invocation, store).await {
        Ok(stdout) => RunOutcome::success(stdout),
        Err(error) => RunOutcome::failure(&error),
    }
}

fn render_error(error: &CliError) -> String {
    match error {
        CliError::Usage(message) => {
            format!("aggbalancerctl: {message}\n\n{}", usage_text())
        }
        CliError::Operation(message) => format!("aggbalancerctl: {message}\n"),
    }
}

fn help_text() -> String {
    format!(
        "aggbalancerctl {}\n\n\
         Usage:\n  \
         aggbalancerctl [--store <spec>] [--init] rules apply <file>\n  \
         aggbalancerctl [--store <spec>] [--init] ring show\n  \
         aggbalancerctl [--store <spec>] [--init] shard move <shard> <node>\n  \
         aggbalancerctl [--store <spec>] [--init] node drain <node> [--timeout-ms N]\n  \
         aggbalancerctl [--store <spec>] [--init] node add <node> <address> [--weight W] [--force]\n  \
         aggbalancerctl [--store <spec>] [--init] node remove <node>\n\n\
         Commands:\n  \
         rules apply <file>          Replace the ring rules from a JSON or YAML file.\n  \
         ring show                   Print the ring document as stable pretty JSON.\n  \
         shard move <shard> <node>   Set a shard override to an active member.\n  \
         node drain <node>           Mark a member draining, then wait for zero shards.\n  \
         node add <node> <addr>      Register a running node (live lease required).\n  \
         node remove <node>          Remove a drained/dead, unreferenced node.\n\n\
         Options:\n  \
         --store <spec>              `local:<path>` or `memory`\n                              \
         (default: {DEFAULT_STORE}).\n                              \
         `memory` starts empty and is intended for tests.\n  \
         --init                      Create an empty 4096-shard ring if none exists.\n  \
         --timeout-ms <millis>       Drain timeout (default: {DEFAULT_DRAIN_TIMEOUT_MS} ms).\n  \
         --weight <number>           Join weight (default: 1.0).\n  \
         --force                     Add without a live lease (controlled bootstrap).\n  \
         -h, --help                  Show this help.\n  \
         -V, --version               Show the version.\n\n\
         Default store: {DEFAULT_STORE}\n",
        env!("CARGO_PKG_VERSION")
    )
}

fn usage_text() -> String {
    format!(
        "Usage:\n  \
         aggbalancerctl [--store <spec>] [--init] rules apply <file>\n  \
         aggbalancerctl [--store <spec>] [--init] ring show\n  \
         aggbalancerctl [--store <spec>] [--init] shard move <shard> <node>\n  \
         aggbalancerctl [--store <spec>] [--init] node drain <node> [--timeout-ms N]\n  \
         aggbalancerctl [--store <spec>] [--init] node add <node> <address> [--weight W] [--force]\n  \
         aggbalancerctl [--store <spec>] [--init] node remove <node>\n\n\
         Run `aggbalancerctl --help` for details. Default store: {DEFAULT_STORE}.\n"
    )
}

fn version_text() -> String {
    format!("aggbalancerctl {}\n", env!("CARGO_PKG_VERSION"))
}

async fn require_ring(ring: &RingStore, init: bool) -> Result<RingDocument, CliError> {
    match ring
        .load()
        .await
        .map_err(|error| coord_error("reading ring", error))?
    {
        Some(loaded) => Ok(loaded.document),
        None if init => match ring.create(RingDocument::default()).await {
            Ok(loaded) => Ok(loaded.document),
            // Another writer created the ring after our load. Treat init as
            // idempotent and continue with that ring.
            Err(CoordError::RingExists) => ring
                .load()
                .await
                .map_err(|error| coord_error("reading ring after create race", error))?
                .map(|loaded| loaded.document)
                .ok_or_else(|| {
                    CliError::operation(format!(
                        "ring document disappeared at {RING_KEY} after initialization"
                    ))
                }),
            Err(error) => Err(coord_error("creating ring", error)),
        },
        None => Err(CliError::operation(format!(
            "ring document not found at {RING_KEY}; pass --init to create an empty ring"
        ))),
    }
}

fn coord_error(context: &str, error: CoordError) -> CliError {
    match error {
        CoordError::RingContention { attempts } => CliError::operation(format!(
            "{context}: ring CAS retries exhausted after {attempts} attempts"
        )),
        other => CliError::operation(format!("{context}: {other}")),
    }
}

fn member_ids(document: &RingDocument) -> Vec<NodeId> {
    document
        .members
        .iter()
        .map(|member| member.id.clone())
        .collect()
}

#[derive(Clone, Debug)]
struct RulesInput {
    rules: Vec<Rule>,
    balancer: Option<BalancerConfig>,
}

#[derive(Debug, Deserialize)]
struct RulesDocument {
    rules: Vec<Rule>,
    #[serde(default)]
    balancer: Option<BalancerConfig>,
}

fn read_rules_file(path: &Path) -> Result<RulesInput, CliError> {
    let text = std::fs::read_to_string(path)
        .map_err(|error| CliError::operation(format!("reading {}: {error}", path.display())))?;
    // YAML is a superset of JSON, so this accepts both file shapes. Try the
    // bare rule list first, then the object form.
    match serde_saphyr::from_str::<Vec<Rule>>(&text) {
        Ok(rules) => Ok(RulesInput {
            rules,
            balancer: None,
        }),
        Err(array_error) => match serde_saphyr::from_str::<RulesDocument>(&text) {
            Ok(document) => Ok(RulesInput {
                rules: document.rules,
                balancer: document.balancer,
            }),
            Err(document_error) => Err(CliError::operation(format!(
                "parsing {}: expected an array of rules or an object with a \"rules\" array \
                 ({array_error}; {document_error})",
                path.display()
            ))),
        },
    }
}

/// Validates and replaces the ring's rules (and optionally its balancer config)
/// with a single compare-and-swap.
pub async fn rules_apply(
    store: Arc<dyn ObjectStore>,
    init: bool,
    file: &Path,
) -> Result<String, CliError> {
    let input = read_rules_file(file)?;
    let ring = RingStore::new(store);
    require_ring(&ring, init).await?;

    let updated = ring
        .update(move |current| {
            let mut next = current.clone();
            next.version = Epoch(
                current
                    .version
                    .0
                    .checked_add(1)
                    .ok_or(CoordError::RingVersionOverflow)?,
            );
            next.rules = input.rules.clone();
            if let Some(balancer) = &input.balancer {
                next.balancer = balancer.clone();
            }

            // Validation happens before any history or ring write.
            validate_balancer(&next.balancer).map_err(CoordError::InvalidRing)?;
            let members = member_ids(&next);
            RuleSet::compile(&next.rules, &members)
                .map_err(|error| CoordError::InvalidRing(error.to_string()))?;
            Ok(next)
        })
        .await
        .map_err(|error| coord_error("applying rules", error))?;

    Ok(format!(
        "ring version: {} -> {}\napplied {} rule(s)\n",
        updated.version.0.saturating_sub(1),
        updated.version.0,
        updated.rules.len()
    ))
}

fn validate_balancer(balancer: &BalancerConfig) -> Result<(), String> {
    if !balancer.imbalance_tolerance.is_finite() || balancer.imbalance_tolerance < 0.0 {
        return Err("balancer.imbalance_tolerance: must be finite and non-negative".to_owned());
    }
    Ok(())
}

/// Prints the ring document as deterministic pretty JSON.
pub async fn ring_show(store: Arc<dyn ObjectStore>, init: bool) -> Result<String, CliError> {
    let ring = RingStore::new(store);
    let document = require_ring(&ring, init).await?;
    render_ring(&document)
}

#[derive(Serialize)]
struct RingView<'a> {
    version: u64,
    shard_count: u32,
    members: Vec<&'a Member>,
    rules: &'a [Rule],
    overrides: &'a BTreeMap<ShardId, NodeId>,
    shard_pins: BTreeMap<ShardId, Vec<&'a str>>,
    balancer: &'a BalancerConfig,
}

fn render_ring(document: &RingDocument) -> Result<String, CliError> {
    let mut members: Vec<&Member> = document.members.iter().collect();
    members.sort_by(|left, right| left.id.cmp(&right.id));

    let mut shard_pins: BTreeMap<ShardId, Vec<&str>> = BTreeMap::new();
    for (shard, nodes) in &document.shard_pins {
        let mut nodes: Vec<&str> = nodes.iter().map(NodeId::as_ref).collect();
        nodes.sort_unstable();
        shard_pins.insert(*shard, nodes);
    }

    let view = RingView {
        version: document.version.0,
        shard_count: document.shard_count,
        members,
        rules: &document.rules,
        overrides: &document.overrides,
        shard_pins,
        balancer: &document.balancer,
    };

    let mut text = serde_json::to_string_pretty(&view)
        .map_err(|error| CliError::operation(format!("encoding ring: {error}")))?;
    text.push('\n');
    Ok(text)
}

fn validate_shard_target(
    document: &RingDocument,
    shard: ShardId,
    node: &NodeId,
) -> Result<(), String> {
    if shard >= document.shard_count {
        return Err(format!(
            "shard {shard} out of range 0..{}",
            document.shard_count
        ));
    }

    match document.member(node) {
        None => Err(format!("unknown member \"{node}\"")),
        Some(member) if member.state != MemberState::Active => Err(format!(
            "member \"{node}\" is {} and cannot receive new shards",
            state_name(member.state)
        )),
        Some(_) => Ok(()),
    }
}

fn state_name(state: MemberState) -> &'static str {
    match state {
        MemberState::Active => "active",
        MemberState::Draining => "draining",
        MemberState::Dead => "dead",
    }
}

/// Sets one shard override through the ring CAS, rejecting unknown or inactive
/// targets.
pub async fn shard_move(
    store: Arc<dyn ObjectStore>,
    init: bool,
    shard: ShardId,
    node: NodeId,
) -> Result<String, CliError> {
    let ring = RingStore::new(store);
    let document = require_ring(&ring, init).await?;
    validate_shard_target(&document, shard, &node).map_err(CliError::Operation)?;

    let target = node.clone();
    let updated = ring
        .update(move |current| {
            validate_shard_target(current, shard, &target).map_err(CoordError::InvalidRing)?;
            let mut next = current.clone();
            next.version = Epoch(
                current
                    .version
                    .0
                    .checked_add(1)
                    .ok_or(CoordError::RingVersionOverflow)?,
            );
            next.overrides.insert(shard, target.clone());
            Ok(next)
        })
        .await
        .map_err(|error| coord_error("moving shard", error))?;

    Ok(format!(
        "ring version: {} -> {}\nshard {shard} -> {node}\n",
        updated.version.0.saturating_sub(1),
        updated.version.0
    ))
}

fn validate_drain_target(document: &RingDocument, node: &NodeId) -> Result<(), String> {
    match document.member(node) {
        None => Err(format!("unknown member \"{node}\"")),
        Some(member) if member.state == MemberState::Dead => {
            Err(format!("member \"{node}\" is dead and cannot be drained"))
        }
        Some(_) => Ok(()),
    }
}

/// Marks a node draining through the ring CAS, then polls placement until it
/// owns no shards. The node is never marked dead.
pub async fn node_drain(
    store: Arc<dyn ObjectStore>,
    init: bool,
    node: NodeId,
    timeout_ms: u64,
) -> Result<String, CliError> {
    let placement = RendezvousPlacement::new();
    node_drain_with_placement(store, init, node, timeout_ms, &placement).await
}

/// `node drain` with an injectable placement implementation.
///
/// Production code uses [`RendezvousPlacement`]; tests use this seam to hold a
/// draining node at a non-zero shard count and exercise the timeout path.
pub async fn node_drain_with_placement(
    store: Arc<dyn ObjectStore>,
    init: bool,
    node: NodeId,
    timeout_ms: u64,
    placement: &dyn Placement,
) -> Result<String, CliError> {
    let ring = RingStore::new(store);
    let document = require_ring(&ring, init).await?;
    validate_drain_target(&document, &node).map_err(CliError::Operation)?;

    let target = node.clone();
    let updated = ring
        .update(move |current| {
            validate_drain_target(current, &target).map_err(CoordError::InvalidRing)?;
            let mut next = current.clone();
            next.version = Epoch(
                current
                    .version
                    .0
                    .checked_add(1)
                    .ok_or(CoordError::RingVersionOverflow)?,
            );
            let member = next
                .member_mut(&target)
                .ok_or_else(|| CoordError::InvalidRing(format!("unknown member \"{target}\"")))?;
            member.state = MemberState::Draining;
            Ok(next)
        })
        .await
        .map_err(|error| coord_error("draining node", error))?;

    let old_version = updated.version.0.saturating_sub(1);
    let new_version = updated.version.0;
    let timeout = Duration::from_millis(timeout_ms);
    let started = tokio::time::Instant::now();

    loop {
        let current = ring
            .load()
            .await
            .map_err(|error| coord_error("reading ring while draining", error))?
            .ok_or_else(|| {
                CliError::operation(format!(
                    "ring document disappeared while draining node {node}"
                ))
            })?;
        let assignment = placement
            .assign(&current.document)
            .map_err(|error| CliError::operation(format!("computing placement: {error}")))?;
        let remaining = assignment
            .iter()
            .filter(|assigned| *assigned == &node)
            .count();

        if remaining == 0 {
            return Ok(format!(
                "ring version: {old_version} -> {new_version}\nnode {node}: draining, owns 0 shards\n"
            ));
        }

        let elapsed = started.elapsed();
        if elapsed >= timeout {
            return Err(CliError::operation(format!(
                "ring version: {old_version} -> {new_version}; node {node} still owns \
                 {remaining} shard(s) after {timeout_ms} ms"
            )));
        }

        let sleep_for = timeout
            .saturating_sub(elapsed)
            .min(Duration::from_millis(DRAIN_POLL_INTERVAL_MS));
        tokio::time::sleep(sleep_for).await;
    }
}
