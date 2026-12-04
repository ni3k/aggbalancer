//! `aggbalancerd` binary entry point.
//!
//! Argument parsing and error rendering live in the library so they can be
//! tested. This file only maps typed failures to process exit codes.

use std::process::ExitCode;

use aggbalancerd::{Config, run};

#[tokio::main]
async fn main() -> ExitCode {
    aggbalancerd::init_tracing();

    let config = match Config::parse() {
        Ok(config) => config,
        Err(error) => {
            error.print();
            return exit_code(error.exit_code());
        }
    };

    match run(config).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("aggbalancerd: {error}");
            exit_code(error.exit_code())
        }
    }
}

fn exit_code(code: i32) -> ExitCode {
    u8::try_from(code.clamp(0, 255))
        .map(ExitCode::from)
        .unwrap_or(ExitCode::FAILURE)
}
