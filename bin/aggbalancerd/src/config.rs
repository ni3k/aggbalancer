//! Command-line and environment configuration for `aggbalancerd`.
//!
//! Parsing never panics: every invalid value produces a typed [`ConfigError`]
//! and the caller chooses the process exit code.

use std::ffi::OsString;
use std::net::SocketAddr;
use std::path::PathBuf;

use aggbalancer_core::NodeId;
use clap::Parser;

/// Default shard count fixed at cluster creation (architecture section 2).
pub const DEFAULT_SHARD_COUNT: u32 = 4096;

/// Default HTTP bind address.
pub const DEFAULT_BIND: &str = "127.0.0.1:8080";

/// Default object store for the demo node.
pub const DEFAULT_STORE: &str = "local:./aggbalancer-data";

/// Default local WAL directory.
pub const DEFAULT_WAL_DIR: &str = "./aggbalancer-wal";

/// Default tenant, stream and view used by the single-node demo.
pub const DEFAULT_TENANT: &str = "demo";
pub const DEFAULT_STREAM: &str = "events";
pub const DEFAULT_VIEW: &str = "events_count";

/// How `--store` names an object-store backend.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StoreSpec {
    /// In-process memory store. Intended for tests and throwaway demos.
    Memory,
    /// A directory-backed [`aggbalancer_objstore::LocalStore`].
    Local(PathBuf),
    /// S3 or an S3-compatible service such as MinIO.
    ///
    /// The default build does not compile the AWS SDK. `Daemon::start` returns
    /// [`crate::DaemonError::UnsupportedStore`] for this variant unless the
    /// crate is built with the `s3` feature.
    S3 {
        bucket: String,
        endpoint: Option<String>,
    },
}

impl StoreSpec {
    /// Parse a `--store` value.
    ///
    /// Accepted forms:
    ///
    /// * `memory`
    /// * `local:<path>`
    /// * `s3:<bucket>` and `s3:<bucket>?endpoint=<url>`
    pub fn parse(value: &str) -> Result<Self, ConfigError> {
        let value = value.trim();
        if value == "memory" {
            return Ok(Self::Memory);
        }
        if let Some(path) = value.strip_prefix("local:") {
            if path.is_empty() {
                return Err(ConfigError::InvalidStore {
                    value: value.to_owned(),
                    message: "`local:` requires a directory path, e.g. `local:./data`".to_owned(),
                });
            }
            return Ok(Self::Local(PathBuf::from(path)));
        }
        if let Some(rest) = value.strip_prefix("s3:") {
            let (bucket, query) = match rest.split_once('?') {
                Some((bucket, query)) => (bucket, Some(query)),
                None => (rest, None),
            };
            if bucket.is_empty() || bucket.contains('/') {
                return Err(ConfigError::InvalidStore {
                    value: value.to_owned(),
                    message: "`s3:` requires a non-empty bucket name without `/`".to_owned(),
                });
            }
            let mut endpoint = None;
            if let Some(query) = query {
                for pair in query.split('&').filter(|pair| !pair.is_empty()) {
                    let Some((key, val)) = pair.split_once('=') else {
                        return Err(ConfigError::InvalidStore {
                            value: value.to_owned(),
                            message: format!("invalid S3 query parameter `{pair}`"),
                        });
                    };
                    match key {
                        "endpoint" => {
                            if val.is_empty() {
                                return Err(ConfigError::InvalidStore {
                                    value: value.to_owned(),
                                    message: "`endpoint` must not be empty".to_owned(),
                                });
                            }
                            endpoint = Some(val.to_owned());
                        }
                        other => {
                            return Err(ConfigError::InvalidStore {
                                value: value.to_owned(),
                                message: format!("unknown S3 query parameter `{other}`"),
                            });
                        }
                    }
                }
            }
            return Ok(Self::S3 {
                bucket: bucket.to_owned(),
                endpoint,
            });
        }
        Err(ConfigError::InvalidStore {
            value: value.to_owned(),
            message: "expected `local:<path>`, `memory` or `s3:<bucket>?endpoint=<url>`".to_owned(),
        })
    }
}

/// Fully validated daemon configuration.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Config {
    /// Node identifier used in leases, WAL keys and manifests.
    pub node_id: NodeId,
    /// HTTP listener address.
    pub bind: SocketAddr,
    /// Object-store backend.
    pub store: StoreSpec,
    /// Create the ring document if it does not exist.
    pub init: bool,
    /// Fixed shard count. Ignored when an existing ring is loaded, but must
    /// match it (a mismatch is a startup error).
    pub shard_count: u32,
    /// Directory holding the local write-ahead log.
    pub wal_dir: PathBuf,
    /// Run the controller (lease + NoopBalancer) loop.
    pub controller: bool,
    /// Demo tenant used to resolve query shards.
    pub tenant: String,
    /// Demo stream used to resolve query shards and the default plan.
    pub stream: String,
    /// Demo result view exposed by the default plan.
    pub view: String,
    /// Override the generated writer incarnation (mostly for tests).
    pub incarnation: Option<u64>,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            node_id: NodeId::from("n1"),
            bind: SocketAddr::from(([127, 0, 0, 1], 8080)),
            store: StoreSpec::Local(PathBuf::from("./aggbalancer-data")),
            init: false,
            shard_count: DEFAULT_SHARD_COUNT,
            wal_dir: PathBuf::from(DEFAULT_WAL_DIR),
            controller: false,
            tenant: DEFAULT_TENANT.to_owned(),
            stream: DEFAULT_STREAM.to_owned(),
            view: DEFAULT_VIEW.to_owned(),
            incarnation: None,
        }
    }
}

impl Config {
    /// Parse the process arguments (`std::env::args_os`) into a [`Config`].
    pub fn parse() -> Result<Self, ConfigError> {
        Self::parse_from(std::env::args_os())
    }

    /// Parse an explicit argument list. The first item is the program name.
    pub fn parse_from<I, T>(args: I) -> Result<Self, ConfigError>
    where
        I: IntoIterator<Item = T>,
        T: Into<OsString> + Clone,
    {
        let cli = Cli::try_parse_from(args).map_err(ConfigError::Cli)?;
        Self::from_cli(cli)
    }

    fn from_cli(cli: Cli) -> Result<Self, ConfigError> {
        let node_id = cli.node_id.trim();
        if node_id.is_empty() {
            return Err(ConfigError::EmptyField { field: "node-id" });
        }
        if node_id.contains('/') || node_id.chars().any(char::is_control) {
            return Err(ConfigError::InvalidField { field: "node-id" });
        }

        let bind =
            cli.bind
                .trim()
                .parse::<SocketAddr>()
                .map_err(|error| ConfigError::InvalidBind {
                    value: cli.bind.clone(),
                    message: error.to_string(),
                })?;

        if cli.shard_count == 0 {
            return Err(ConfigError::InvalidShardCount(cli.shard_count));
        }

        if cli.wal_dir.as_os_str().is_empty() {
            return Err(ConfigError::EmptyField { field: "wal-dir" });
        }

        for (field, value) in [
            ("tenant", cli.tenant.as_str()),
            ("stream", cli.stream.as_str()),
            ("view", cli.view.as_str()),
        ] {
            if value.trim().is_empty() {
                return Err(ConfigError::EmptyField { field });
            }
            if value.contains('/') || value.chars().any(char::is_control) {
                return Err(ConfigError::InvalidField { field });
            }
        }

        Ok(Self {
            node_id: NodeId::from(node_id.to_owned()),
            bind,
            store: StoreSpec::parse(&cli.store)?,
            init: cli.init,
            shard_count: cli.shard_count,
            wal_dir: cli.wal_dir,
            controller: cli.controller,
            tenant: cli.tenant,
            stream: cli.stream,
            view: cli.view,
            incarnation: cli.incarnation,
        })
    }
}

/// Raw clap surface. Kept private so [`Config`] remains the validated type.
#[derive(Debug, Parser)]
#[command(
    name = "aggbalancerd",
    version,
    about = "aggbalancer cluster node",
    long_about = "Runs a shard-serving aggbalancer node: ingest, query, metrics, \
                  lease heartbeats, ring watching and the shard lifecycle."
)]
struct Cli {
    /// Node identifier (also used in `nodes/<id>/lease`).
    #[arg(long, env = "AGGBALANCER_NODE_ID", default_value = "n1")]
    node_id: String,

    /// HTTP bind address.
    #[arg(long, env = "AGGBALANCER_BIND", default_value = DEFAULT_BIND)]
    bind: String,

    /// Object store: `local:<path>`, `memory` or `s3:<bucket>?endpoint=<url>`.
    #[arg(long, env = "AGGBALANCER_STORE", default_value = DEFAULT_STORE)]
    store: String,

    /// Create the ring document (one active member: this node) if missing.
    #[arg(long, env = "AGGBALANCER_INIT")]
    init: bool,

    /// Fixed shard count used when creating a ring.
    #[arg(
        long,
        env = "AGGBALANCER_SHARD_COUNT",
        default_value_t = DEFAULT_SHARD_COUNT
    )]
    shard_count: u32,

    /// Directory for the local write-ahead log.
    #[arg(long, env = "AGGBALANCER_WAL_DIR", default_value = DEFAULT_WAL_DIR)]
    wal_dir: PathBuf,

    /// Run the controller loop with the no-op balancer.
    #[arg(long, env = "AGGBALANCER_CONTROLLER")]
    controller: bool,

    /// Demo tenant used to resolve query shards.
    #[arg(long, env = "AGGBALANCER_TENANT", default_value = DEFAULT_TENANT)]
    tenant: String,

    /// Demo stream used to resolve query shards and the default plan.
    #[arg(long, env = "AGGBALANCER_STREAM", default_value = DEFAULT_STREAM)]
    stream: String,

    /// Demo result view exposed by the default plan.
    #[arg(long, env = "AGGBALANCER_VIEW", default_value = DEFAULT_VIEW)]
    view: String,

    /// Override the generated writer incarnation.
    #[arg(long, env = "AGGBALANCER_INCARNATION")]
    incarnation: Option<u64>,
}

/// Typed configuration failures.
#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    /// clap rejected the argument list.
    #[error("{0}")]
    Cli(#[from] clap::Error),

    /// `--bind` was not a socket address.
    #[error("invalid --bind {value:?}: {message}")]
    InvalidBind {
        /// Original value.
        value: String,
        /// Underlying parse error.
        message: String,
    },

    /// `--store` was malformed or named an unknown backend.
    #[error("invalid --store {value:?}: {message}")]
    InvalidStore {
        /// Original value.
        value: String,
        /// Explanation.
        message: String,
    },

    /// Shard count must be positive.
    #[error("invalid --shard-count {0}: must be greater than zero")]
    InvalidShardCount(u32),

    /// A required textual option was empty.
    #[error("--{field} must not be empty")]
    EmptyField {
        /// Option name without `--`.
        field: &'static str,
    },

    /// A value cannot be stored in an object key or URL path.
    #[error("--{field} must not contain '/' or control characters")]
    InvalidField {
        /// Option name without `--`.
        field: &'static str,
    },
}

impl ConfigError {
    /// Process exit code for this error. clap's usage errors use 2; help and
    /// version use 0. Every application-level validation error uses 1.
    #[must_use]
    pub fn exit_code(&self) -> i32 {
        match self {
            Self::Cli(error) => error.exit_code(),
            _ => 1,
        }
    }

    /// Render the error the way clap would (including help/usage text).
    pub fn print(&self) {
        match self {
            Self::Cli(error) => {
                let _ = error.print();
            }
            other => eprintln!("aggbalancerd: {other}"),
        }
    }
}
