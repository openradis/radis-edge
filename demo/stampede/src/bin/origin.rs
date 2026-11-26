//! RADIS stampede demo: the simulated origin.
//!
//! Serves `GET /article/{id}` with a real RADIS delivery policy (public,
//! browser 10s / shared 60s / stale-while-revalidate 300s, grouped by
//! article and index) and `POST /article/{id}/edit` (no_store +
//! `Cache-Group-Invalidation`), and counts every request it actually
//! serves at `GET /counters` — the number the stampede demo is about.

use std::time::Duration;

use stampede::origin::build_router;

fn arg(flag: &str, default: &str) -> String {
    let args: Vec<String> = std::env::args().collect();
    args.iter()
        .position(|a| a == flag)
        .and_then(|i| args.get(i + 1))
        .cloned()
        .unwrap_or_else(|| default.to_string())
}

#[tokio::main]
async fn main() {
    let listen = arg("--listen", "127.0.0.1:3000");
    let delay_ms: u64 = arg("--delay-ms", "200")
        .parse()
        .expect("--delay-ms must be a number");

    let router = build_router(Duration::from_millis(delay_ms));
    let listener = tokio::net::TcpListener::bind(&listen)
        .await
        .unwrap_or_else(|e| panic!("failed to bind {listen}: {e}"));

    println!("stampede origin listening on http://{listen}  (render delay: {delay_ms}ms)");
    println!();
    println!("routes:");
    println!(
        "  GET  /article/{{id}}        rendered article (public, browser 10s / shared 60s / swr 300s)"
    );
    println!(
        "  POST /article/{{id}}/edit   edit an article   (no_store + Cache-Group-Invalidation)"
    );
    println!("  GET  /counters             request counters   (no_store, never counts itself)");
    println!("  POST /counters/reset       zero the counters");
    println!();
    println!("try:");
    println!("  curl -i http://{listen}/article/1");
    println!("  curl -s http://{listen}/counters");
    println!("  curl -i -X POST --data 'edited!' http://{listen}/article/1/edit");

    axum::serve(listener, router).await.unwrap();
}
