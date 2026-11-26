//! Wire regressions for forwarding identity, Vary selection and body framing.
mod support;

use axum::{
    Router,
    body::{Body, Bytes},
    extract::State,
    http::{HeaderMap, Uri},
    response::Response,
    routing::any,
};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

type Observations = Arc<Mutex<Vec<(String, HeaderMap)>>>;

async fn origin(
    State(seen): State<Observations>,
    uri: Uri,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    seen.lock()
        .unwrap()
        .push((uri.path().to_owned(), headers.clone()));
    let flavor = headers
        .get("x-flavor")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("plain");
    let payload = if uri.path() == "/echo" {
        body
    } else {
        Bytes::from(flavor.to_owned())
    };
    // Unknown-length output exercises chunked response forwarding too.
    let stream = futures_util::stream::iter([Ok::<_, std::io::Error>(payload)]);
    Response::builder()
        .status(200)
        .header("cache-control", "public, max-age=300")
        .header("vary", "X-Flavor")
        .header("etag", format!("\"{flavor}\""))
        .header("connection", "X-Origin-Hop")
        .header("x-origin-hop", "must-not-escape")
        .body(Body::from_stream(stream))
        .unwrap()
}

async fn setup() -> (support::Edge, Observations, tokio::task::JoinHandle<()>) {
    let seen = Observations::default();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let app = Router::new().fallback(any(origin)).with_state(seen.clone());
    let task = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    let edge = support::spawn_edge_at(addr, support::EdgeOptions::default()).await;
    (edge, seen, task)
}

#[tokio::test]
async fn nominated_vary_fields_never_poison_another_representation() {
    let (edge, seen, task) = setup().await;
    let c = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap();
    for path in ["/cold", "/conditional"] {
        let url = format!("{}{path}", edge.base);
        let warm = c
            .get(&url)
            .header("x-flavor", "chocolate")
            .send()
            .await
            .unwrap();
        assert_eq!(warm.text().await.unwrap(), "chocolate");
        if path == "/conditional" {
            assert_eq!(
                c.get(&url).send().await.unwrap().text().await.unwrap(),
                "plain"
            );
        }
        let nominated = c
            .get(&url)
            .header("x-flavor", "chocolate")
            .header("connection", "X-Flavor, X-Client-Hop")
            .header("x-client-hop", "must-not-escape")
            .header("cache-control", "no-cache")
            .send()
            .await
            .unwrap();
        assert!(!nominated.headers().contains_key("x-origin-hop"));
        assert_eq!(nominated.text().await.unwrap(), "plain");
        let after = c
            .get(&url)
            .header("x-flavor", "chocolate")
            .send()
            .await
            .unwrap();
        assert!(support::cache_status(&after).contains("hit"));
        assert_eq!(after.text().await.unwrap(), "chocolate");
        let absent = c.get(&url).send().await.unwrap();
        assert!(support::cache_status(&absent).contains("hit"));
        assert_eq!(absent.text().await.unwrap(), "plain");
    }
    let observations = seen.lock().unwrap();
    assert_eq!(observations.len(), 5, "cache hits must not reach origin");
    assert!(
        observations
            .iter()
            .all(|(_, h)| !h.contains_key("x-client-hop"))
    );
    let (_, conditional) = observations.last().unwrap();
    assert!(!conditional.contains_key("x-flavor"));
    assert_eq!(conditional.get("if-none-match").unwrap(), "\"plain\"");
    task.abort();
}

#[tokio::test]
async fn ordinary_forwarding_strips_nominated_fields_and_preserves_streamed_bodies() {
    let (edge, seen, task) = setup().await;
    for framing in ["Content-Length: 7\r\n", "Transfer-Encoding: chunked\r\n"] {
        let addr = edge.base.strip_prefix("http://").unwrap();
        let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
        let body = if framing.starts_with("Transfer") {
            "7\r\npayload\r\n0\r\n\r\n"
        } else {
            "payload"
        };
        let request = format!(
            "POST /echo HTTP/1.1\r\nHost: {addr}\r\nConnection: close, X-Client-Hop\r\nX-Client-Hop: must-not-escape\r\n{framing}\r\n{body}"
        );
        stream.write_all(request.as_bytes()).await.unwrap();
        let mut response = Vec::new();
        tokio::time::timeout(Duration::from_secs(5), stream.read_to_end(&mut response))
            .await
            .unwrap()
            .unwrap();
        let response = String::from_utf8(response).unwrap();
        assert!(response.starts_with("HTTP/1.1 200"), "{response}");
        assert!(response.contains("payload"), "{response}");
        assert!(
            !response.to_ascii_lowercase().contains("x-origin-hop"),
            "{response}"
        );
    }
    let observations = seen.lock().unwrap();
    assert_eq!(observations.len(), 2);
    assert!(
        observations
            .iter()
            .all(|(_, h)| !h.contains_key("x-client-hop"))
    );
    task.abort();
}
