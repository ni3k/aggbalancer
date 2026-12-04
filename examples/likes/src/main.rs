//! Binary entry point for the like/unlike example.
//!
//! ```text
//! aggbalancer-example-likes --bind 127.0.0.1:8080 \
//!     --data-dir ./data --wal-dir ./wal
//! ```

use std::env;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;

use aggbalancer_core::{Clock, Incarnation, NodeId, SystemClock};
use aggbalancer_example_likes::{LikesConfig, LikesService, router};
use tokio::net::TcpListener;

#[derive(Debug)]
struct Args {
    bind: String,
    data_dir: PathBuf,
    wal_dir: PathBuf,
    node_id: NodeId,
    incarnation: Incarnation,
}

impl Default for Args {
    fn default() -> Self {
        let wall = SystemClock.wall_millis();
        // A fresh incarnation on every process start is what lets recovery
        // distinguish this writer from the previous one.
        let incarnation = wall ^ (u64::from(std::process::id()) << 32);
        Self {
            bind: "127.0.0.1:8080".to_owned(),
            data_dir: PathBuf::from("./data"),
            wal_dir: PathBuf::from("./wal"),
            node_id: NodeId("likes-node".to_owned()),
            incarnation: Incarnation(incarnation.max(1)),
        }
    }
}

fn usage() -> &'static str {
    "\
aggbalancer-example-likes — like/unlike example on the aggbalancer shard runtime

USAGE:
    aggbalancer-example-likes [OPTIONS]

OPTIONS:
    --bind <ADDR>          Address to listen on (default: 127.0.0.1:8080)
    --data-dir <PATH>      Local object-store root (default: ./data)
    --wal-dir <PATH>       Local WAL directory (default: ./wal)
    --node-id <ID>         Node id in the single-node ring (default: likes-node)
    --incarnation <N>      Writer incarnation (default: fresh per process)
    -h, --help             Print this help
"
}

fn parse_args() -> Result<Args, String> {
    let mut args = Args::default();
    let mut iter = env::args().skip(1);
    while let Some(flag) = iter.next() {
        match flag.as_str() {
            "--bind" => {
                args.bind = iter
                    .next()
                    .ok_or_else(|| "--bind requires a value".to_owned())?;
            }
            "--data-dir" => {
                args.data_dir = PathBuf::from(
                    iter.next()
                        .ok_or_else(|| "--data-dir requires a value".to_owned())?,
                );
            }
            "--wal-dir" => {
                args.wal_dir = PathBuf::from(
                    iter.next()
                        .ok_or_else(|| "--wal-dir requires a value".to_owned())?,
                );
            }
            "--node-id" => {
                args.node_id = NodeId(
                    iter.next()
                        .ok_or_else(|| "--node-id requires a value".to_owned())?,
                );
            }
            "--incarnation" => {
                let value = iter
                    .next()
                    .ok_or_else(|| "--incarnation requires a value".to_owned())?;
                let parsed = value.parse::<u64>().map_err(|_| {
                    format!("--incarnation must be an unsigned integer, got {value:?}")
                })?;
                args.incarnation = Incarnation(parsed);
            }
            "-h" | "--help" => {
                print!("{}", usage());
                std::process::exit(0);
            }
            other => return Err(format!("unknown argument {other:?}; use --help")),
        }
    }
    Ok(args)
}

#[tokio::main]
async fn main() -> ExitCode {
    match run().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("aggbalancer-example-likes: {error}");
            ExitCode::FAILURE
        }
    }
}

async fn run() -> Result<(), Box<dyn std::error::Error>> {
    let args = parse_args()?;
    let config = LikesConfig::new(&args.data_dir, &args.wal_dir)
        .with_node_id(args.node_id)
        .with_incarnation(args.incarnation);
    let service = Arc::new(LikesService::open(config).await?);
    let app = router(Arc::clone(&service));

    let listener = TcpListener::bind(&args.bind).await?;
    println!(
        "aggbalancer-example-likes listening on {} (node {}, incarnation {}, shard {})",
        listener.local_addr()?,
        service.config().node_id,
        service.config().incarnation.0,
        service.shard()
    );
    axum::serve(listener, app).await?;
    Ok(())
}
