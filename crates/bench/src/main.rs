use std::env;

use aggbalancer_bench::{BenchConfig, BenchError, run};

fn usage() {
    println!(
        "aggbalancer-bench: deterministic v0 benchmarks\n\
         \n\
         Usage:\n\
           aggbalancer-bench            standard 4096-shard / 100k-record run\n\
           aggbalancer-bench --smoke    tiny CI run\n\
         \n\
         Set AGG_BENCH_TMPDIR to choose where the WAL workload writes."
    );
}

#[tokio::main]
async fn main() -> Result<(), BenchError> {
    let args: Vec<String> = env::args().skip(1).collect();
    let config = match args.as_slice() {
        [] => BenchConfig::standard(),
        [flag] if flag.as_str() == "--smoke" => BenchConfig::smoke(),
        [flag] if flag.as_str() == "--help" || flag.as_str() == "-h" => {
            usage();
            return Ok(());
        }
        _ => {
            eprintln!("unrecognized arguments: {}", args.join(" "));
            usage();
            std::process::exit(2);
        }
    };

    let report = run(&config).await?;
    print!("{}", report.render());
    Ok(())
}
