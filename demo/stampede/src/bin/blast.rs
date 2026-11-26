//! RADIS stampede demo: the load generator.
//!
//! Fires many concurrent requests at one URL and reports latency,
//! throughput, and — the headline number — how many of those requests the
//! origin actually had to serve.

use stampede::blast::{BlastConfig, run};

fn arg(flag: &str) -> Option<String> {
    let args: Vec<String> = std::env::args().collect();
    args.iter()
        .position(|a| a == flag)
        .and_then(|i| args.get(i + 1))
        .cloned()
}

fn arg_or(flag: &str, default: &str) -> String {
    arg(flag).unwrap_or_else(|| default.to_string())
}

#[tokio::main]
async fn main() {
    let url = arg("--url").expect("--url is required, e.g. --url http://127.0.0.1:8080/article/1");
    let concurrency: usize = arg_or("--concurrency", "10000")
        .parse()
        .expect("--concurrency must be a number");
    let requests: usize = arg("--requests")
        .map(|v| v.parse().expect("--requests must be a number"))
        .unwrap_or(concurrency);
    let origin_counters_url = arg_or("--origin-counters", "http://127.0.0.1:3000/counters");
    let edge_status_url = arg_or(
        "--edge-status",
        "http://127.0.0.1:8080/.well-known/radis/status",
    );
    let assert_max_origin: Option<u64> = arg("--assert-max-origin")
        .map(|v| v.parse().expect("--assert-max-origin must be a number"));
    let key_space: usize = arg_or("--key-space", "1")
        .parse()
        .expect("--key-space must be a number");
    let assert_max_origin_concurrency: Option<u64> =
        arg("--assert-max-origin-concurrency").map(|v| {
            v.parse()
                .expect("--assert-max-origin-concurrency must be a number")
        });

    let config = BlastConfig {
        url,
        expected_body: arg("--expect-body"),
        concurrency,
        requests,
        origin_counters_url,
        edge_status_url,
        key_space,
        assert_max_origin_concurrency,
    };

    let report = run(&config).await;
    print!("{report}");

    let code = report
        .exit_code(assert_max_origin)
        .max(report.concurrency_exit_code());
    std::process::exit(code);
}
