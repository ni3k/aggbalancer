//! `aggbalancerctl` is the operator CLI (issue #18).

use std::io::Write;

fn main() {
    let args: Vec<String> = std::env::args_os()
        .skip(1)
        .map(|arg| arg.to_string_lossy().into_owned())
        .collect();

    let runtime = match tokio::runtime::Runtime::new() {
        Ok(runtime) => runtime,
        Err(error) => {
            eprintln!("aggbalancerctl: could not start runtime: {error}");
            std::process::exit(1);
        }
    };

    let outcome = runtime.block_on(aggbalancerctl::run(&args));

    let mut stdout = std::io::stdout().lock();
    let _ = stdout.write_all(outcome.stdout.as_bytes());
    let _ = stdout.flush();
    drop(stdout);

    let mut stderr = std::io::stderr().lock();
    let _ = stderr.write_all(outcome.stderr.as_bytes());
    let _ = stderr.flush();
    drop(stderr);

    std::process::exit(outcome.code);
}
