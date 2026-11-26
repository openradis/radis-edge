//! Credentials must survive help/error diagnostics without disclosure.
use clap::Parser;
use radis_edge::config::Cli;
use std::process::Command;

#[test]
fn environment_token_is_hidden_in_help_and_errors() {
    let token = "synthetic-edge-secret-must-not-appear";
    for args in [vec!["--help"], vec!["--unknown-audit-option"]] {
        let output = Command::new(env!("CARGO_BIN_EXE_radis-edge"))
            .args(&args)
            .env("RADIS_EDGE_AUTH_TOKEN", token)
            .output()
            .unwrap();
        let combined = format!(
            "{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(!combined.contains(token));
        assert!(!combined.is_empty());
    }
    let cli = Cli::try_parse_from([
        "radis-edge",
        "--auth-token",
        token,
        "--invalidate-origin",
        "http://example.test",
    ])
    .unwrap();
    assert!(!format!("{cli:?}").contains(token));
    let config = radis_edge::config::Config::from_cli(cli).unwrap();
    assert!(!format!("{config:?}").contains(token));
}

/// Run the edge with the token in its environment and `rust_log` (or the
/// binary's default filter), send `requests` over raw sockets, and return
/// everything it logged.
fn edge_log_after(token: &str, rust_log: Option<&str>, requests: &[Vec<u8>]) -> String {
    use std::io::{Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::time::{Duration, Instant};

    let port = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let log_path = std::env::temp_dir().join(format!(
        "radis-edge-redaction-{}-{port}.log",
        std::process::id()
    ));
    let log = std::fs::File::create(&log_path).unwrap();
    let mut command = Command::new(env!("CARGO_BIN_EXE_radis-edge"));
    command
        .args([
            "--listen",
            &format!("127.0.0.1:{port}"),
            "--origin",
            "127.0.0.1:9",
        ])
        .args(["--invalidate-origin", &format!("http://127.0.0.1:{port}")])
        .env("RADIS_EDGE_AUTH_TOKEN", token)
        .env_remove("RUST_LOG")
        .stdout(std::process::Stdio::null())
        .stderr(log);
    if let Some(filter) = rust_log {
        command.env("RUST_LOG", filter);
    }
    let mut child = command.spawn().unwrap();
    let deadline = Instant::now() + Duration::from_secs(20);
    while TcpStream::connect(("127.0.0.1", port)).is_err() {
        assert!(Instant::now() < deadline, "edge did not start");
        std::thread::sleep(Duration::from_millis(25));
    }
    for request in requests {
        let mut stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        stream.write_all(request).unwrap();
        let mut sink = Vec::new();
        let _ = stream.read_to_end(&mut sink);
        assert!(!sink.is_empty(), "edge did not answer the request");
        if request
            .windows(b"Bad Header:".len())
            .any(|w| w == b"Bad Header:")
        {
            assert!(
                sink.starts_with(b"HTTP/1.1 400"),
                "malformed header was not rejected: {sink:?}"
            );
        }
    }
    std::thread::sleep(Duration::from_millis(200));
    let _ = child.kill();
    let _ = child.wait();
    let logged = std::fs::read_to_string(&log_path).unwrap_or_default();
    let _ = std::fs::remove_file(&log_path);
    logged
}

fn invalidation_request(port_marker: &str, authorization: &str, trailing: &str) -> Vec<u8> {
    format!(
        "POST /.well-known/radis/invalidate HTTP/1.1\r\n\
         Host: {port_marker}\r\n\
         Authorization: {authorization}\r\n\
         Cache-Group-Invalidation: \"article:7\"\r\n\
         {trailing}\
         Connection: close\r\n\
         \r\n"
    )
    .into_bytes()
}

#[test]
fn the_invalidation_token_never_reaches_the_log_at_the_default_filter() {
    // Pingora 0.9 rejects malformed headers with 400 and logs their bytes
    // only at debug. Exercise both filters, retaining a positive control
    // where raw diagnostics are enabled.
    let token = "synthetic-edge-secret-must-not-be-logged";
    let marker = "visible-diagnostic-marker";
    for filter in [None, Some("debug")] {
        let logged = edge_log_after(
            token,
            filter,
            &[
                invalidation_request(
                    "edge.test",
                    &format!("Bearer {marker}"),
                    "Bad Header: x\r\n",
                ),
                invalidation_request("edge.test", &format!("Bearer {token}"), "Bad Header: x\r\n"),
            ],
        );
        if filter.is_some() {
            assert!(
                logged.contains(marker),
                "control: malformed request was not logged: {logged}"
            );
        }
        assert!(
            !logged.contains(token),
            "credential written to {filter:?} log: {logged}"
        );
    }
}

#[test]
fn the_invalidation_token_never_reaches_the_log_at_trace() {
    let token = "synthetic-edge-secret-must-not-be-logged";
    let logged = edge_log_after(
        token,
        Some("trace"),
        &[invalidation_request(
            "edge.test",
            &format!("Bearer {token}"),
            "",
        )],
    );
    assert!(
        logged.contains("/.well-known/radis/invalidate"),
        "control: nothing traced:\n{logged}"
    );
    assert!(
        !logged.contains(token),
        "the invalidation credential was written to the trace log"
    );
}

#[test]
fn redacted_debug_keeps_every_non_secret_setting() {
    // Redaction replaces the one secret; it must not hide the allowlist,
    // the bounds or the timeouts an operator debugging a deployment needs.
    let token = "synthetic-edge-secret-must-not-appear";
    let cli = Cli::try_parse_from([
        "radis-edge",
        "--auth-token",
        token,
        "--invalidate-origin",
        "http://allowlisted.example",
        "--max-entries",
        "4242",
        "--origin-max-inflight",
        "7",
    ])
    .unwrap();
    let cli_debug = format!("{cli:?}");
    let config_debug = format!("{:?}", radis_edge::config::Config::from_cli(cli).unwrap());
    for (what, debug) in [("Cli", &cli_debug), ("Config", &config_debug)] {
        assert!(!debug.contains(token), "{what}: {debug}");
        assert!(debug.contains("[REDACTED]"), "{what}: {debug}");
        for setting in [
            "http://allowlisted.example",
            "4242",
            "max_body_bytes",
            "collapse_wait",
            "7",
        ] {
            assert!(debug.contains(setting), "{what} hides {setting:?}: {debug}");
        }
    }
}
