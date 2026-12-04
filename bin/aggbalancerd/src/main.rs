//! `aggbalancerd` runs a cluster node.
//!
//! The binary is a thin shell around `aggbalancer-shard` plus the ingest and
//! query endpoints; the pieces land in issues #15-#17.

fn main() {
    println!(
        "aggbalancerd {} (node runtime not wired yet; see issues #15-#17)",
        env!("CARGO_PKG_VERSION")
    );
}
