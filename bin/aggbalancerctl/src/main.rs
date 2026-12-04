//! `aggbalancerctl` is the operator CLI (issue #18).
//!
//! Planned subcommands:
//!
//! ```text
//! ctl rules apply <file>
//! ctl ring show
//! ctl shard move <shard> <node>
//! ctl node drain <node>
//! ```

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args.first().map(String::as_str) {
        None => {
            println!(
                "aggbalancerctl {}\n\nusage: ctl <rules|ring|shard|node> ...",
                env!("CARGO_PKG_VERSION")
            );
        }
        Some(command) => {
            eprintln!("aggbalancerctl: `{command}` is not implemented yet (issue #18)");
            std::process::exit(2);
        }
    }
}
