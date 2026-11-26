//! Regression for the October 2 release validation: a Host port component
//! that is not a u16 (`shop.example:99999`, `:abc`, `:+80`) was normalized
//! away, so the edge keyed the request under the default-port origin while
//! forwarding the unmodified Host upstream, and the response it cached
//! answered later requests for the default-port origin.
mod support;

use std::time::Duration;

use axum::Router;
use axum::http::HeaderMap;
use axum::response::IntoResponse;
use axum::routing::get;
use support::{EdgeOptions, spawn_edge_at};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

/// An origin that reflects the Host it received into a cacheable body.
async fn reflecting_origin() -> std::net::SocketAddr {
    let app = Router::new().route(
        "/{page}",
        get(|headers: HeaderMap| async move {
            let host = headers
                .get("host")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("<none>")
                .to_string();
            (
                [("cache-control", "public, max-age=60")],
                format!("links-built-for={host}"),
            )
                .into_response()
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    addr
}

async fn raw_get(edge_authority: &str, host: &str, path: &str) -> String {
    let mut stream = TcpStream::connect(edge_authority).await.unwrap();
    let request = format!("GET {path} HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\n\r\n");
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut out = Vec::new();
    tokio::time::timeout(Duration::from_secs(5), stream.read_to_end(&mut out))
        .await
        .expect("edge answered")
        .unwrap();
    String::from_utf8_lossy(&out).into_owned()
}

fn status_line(response: &str) -> &str {
    response.lines().next().unwrap_or("")
}

fn body(response: &str) -> &str {
    response.split("\r\n\r\n").nth(1).unwrap_or("")
}

#[tokio::test]
async fn a_host_port_that_is_not_a_u16_must_not_alias_the_default_origin_cache_key() {
    let origin = reflecting_origin().await;
    let edge = spawn_edge_at(origin, EdgeOptions::default()).await;
    let authority = edge.base.strip_prefix("http://").unwrap().to_string();

    // Positive control: a valid non-default port is a different origin and
    // a different cache entry, so it cannot affect the default-port origin.
    let control = raw_get(&authority, "control.example:8080", "/control").await;
    assert_eq!(
        body(&control),
        "links-built-for=control.example:8080",
        "{control}"
    );
    let control_victim = raw_get(&authority, "control.example", "/control").await;
    assert_eq!(
        body(&control_victim),
        "links-built-for=control.example",
        "valid ports are keyed separately: {control_victim}"
    );

    // Negative cases: the attacker's request must be rejected or keyed
    // apart; it must not populate shop.example's entry.
    let mut poisoned = Vec::new();
    for (path, attacker_host) in [
        ("/p1", "shop.example:99999"),
        ("/p2", "shop.example:abc"),
        ("/p3", "shop.example:+80"),
    ] {
        let attacker = raw_get(&authority, attacker_host, path).await;
        let victim = raw_get(&authority, "shop.example", path).await;
        println!(
            "Host: {attacker_host:<20} -> {:<26} | then Host: shop.example -> {} body={:?}",
            status_line(&attacker),
            status_line(&victim),
            body(&victim)
        );
        if body(&victim) != "links-built-for=shop.example" {
            poisoned.push(format!(
                "{attacker_host} poisoned {path}: {:?}",
                body(&victim)
            ));
        }
    }
    assert!(poisoned.is_empty(), "{poisoned:#?}");
}
