//! DecentDB 3.0.0 readiness audit harness.
//!
//! Isolated audit tool. Every measurement path uses only DecentDB's public
//! Rust APIs; no production code is modified.

mod common;
mod concurrency;
mod crash;
mod indexbench;
mod ingest;
mod probe;
mod lifecycle;
mod querybench;
mod rowgen;

fn main() {
    let args = common::Args::parse();
    match args.command.as_str() {
        "ingest" => ingest::run(&args),
        "lifecycle" => lifecycle::run(&args),
        "query" => querybench::run(&args),
        "index" => indexbench::run(&args),
        "concurrency" => concurrency::run(&args),
        "reader-child" => concurrency::reader_child(&args),
        "writer-child" => concurrency::writer_child(&args),
        "crash" => crash::run(&args),
        "crash-child" => crash::child_entry(&args),
        "probe" => probe::run(&args),
        other => {
            eprintln!("unknown command: {other}");
            std::process::exit(2);
        }
    }
}
