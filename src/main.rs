//! `radis-edge` binary entry point: parse configuration, build the shared
//! state, and hand a [`RadisEdge`] service to pingora's server.
//!
//! Everything interesting lives in the library half of this crate; see the
//! `radis_edge` crate docs.

use std::process::ExitCode;

use clap::Parser;
use pingora::server::Server;
use pingora::server::configuration::{Opt, ServerConf};
use radis_edge::config::{Cli, Config};
use radis_edge::proxy::RadisEdge;
use radis_edge::state::EdgeState;
use radis_edge::wellknown;

fn main() -> ExitCode {
    let cli = Cli::parse();
    init_logging(
        cli.auth_token
            .iter()
            .filter(|token| !token.is_empty())
            .cloned()
            .collect(),
    );

    let cfg = match Config::from_cli(cli) {
        Ok(cfg) => cfg,
        Err(message) => {
            eprintln!("radis-edge: {message}");
            return ExitCode::FAILURE;
        }
    };

    if cfg.auth_token.is_none() {
        log::warn!(
            "no --auth-token configured: {} is NOT exposed (delivery profile §5.4 forbids an \
             unauthenticated invalidation endpoint)",
            wellknown::INVALIDATE_PATH
        );
    }

    if let Some(admission) = cfg.origin_admission
        && admission.queue_wait >= cfg.collapse_wait
    {
        log::warn!(
            "--origin-queue-wait-ms ({} ms) is not shorter than --collapse-wait-ms ({} ms): a \
             flight leader can still be queued for capacity when the requests collapsed behind it \
             run out of patience, and those will be answered 504 rather than duplicating its \
             origin request",
            admission.queue_wait.as_millis(),
            cfg.collapse_wait.as_millis()
        );
    }

    banner(&cfg);

    let state = EdgeState::new(cfg.clone());
    let server_conf = ServerConf {
        threads: cfg.threads,
        // Nothing here should ever daemonize or write a pid file: this is a
        // foreground process an operator (or a test harness) supervises.
        daemon: false,
        ..ServerConf::default()
    };

    // `Opt::default()` rather than `Opt::parse_args()`: pingora would
    // otherwise try to parse this binary's own flags as its own.
    let mut server = Server::new_with_opt_and_conf(Opt::default(), server_conf);
    server.bootstrap();

    let mut service =
        pingora::proxy::http_proxy_service(&server.configuration, RadisEdge::new(state));
    service.add_tcp(&cfg.listen);
    server.add_service(service);

    server.run_forever();
}

/// Install `env_logger` behind a filter that removes the out-of-band
/// credential from every record. The proxy chassis formats raw request
/// headers itself: an unparseable header block at `debug`, and every request
/// header at `trace`.
fn init_logging(secrets: Vec<String>) {
    let inner = env_logger::Builder::from_env(
        env_logger::Env::default().default_filter_or("radis_edge=info,pingora_core=warn,warn"),
    )
    .build();
    let max_level = inner.filter();
    let mut secrets: Vec<String> = secrets
        .into_iter()
        .flat_map(|secret| [secret.escape_debug().to_string(), secret])
        .collect();
    secrets.dedup();
    log::set_boxed_logger(Box::new(Redacting { inner, secrets }))
        .expect("the logger is installed once, before anything logs");
    log::set_max_level(max_level);
}

struct Redacting {
    inner: env_logger::Logger,
    secrets: Vec<String>,
}

impl log::Log for Redacting {
    fn enabled(&self, metadata: &log::Metadata<'_>) -> bool {
        self.inner.enabled(metadata)
    }

    fn log(&self, record: &log::Record<'_>) {
        if !self.inner.matches(record) {
            return;
        }
        let message = record.args().to_string();
        if !self
            .secrets
            .iter()
            .any(|secret| message.contains(secret.as_str()))
        {
            return self.inner.log(record);
        }
        let redacted = self.secrets.iter().fold(message, |text, secret| {
            text.replace(secret.as_str(), "[REDACTED]")
        });
        self.inner.log(
            &log::Record::builder()
                .args(format_args!("{redacted}"))
                .level(record.level())
                .target(record.target())
                .module_path(record.module_path())
                .file(record.file())
                .line(record.line())
                .build(),
        );
    }

    fn flush(&self) {
        self.inner.flush();
    }
}

fn banner(cfg: &Config) {
    println!("radis-edge listening on http://{}", cfg.listen);
    println!("  origin           http://{}", cfg.origin_raw);
    println!("  external scheme  {}", cfg.external_scheme.as_str());
    println!(
        "  cache            {} stored responses max, {} variants per key, {} bytes max body",
        cfg.max_entries, cfg.max_variants_per_key, cfg.max_body_bytes
    );
    println!(
        "  cache budget     {} bytes total (bodies + headers + keys + selectors + groups)",
        cfg.max_cache_bytes
    );
    println!(
        "  invalidation     POST {} ({})",
        wellknown::INVALIDATE_PATH,
        if cfg.auth_token.is_some() {
            "Bearer token required"
        } else {
            "DISABLED: no --auth-token"
        }
    );
    if cfg.auth_token.is_some() {
        println!(
            "  invalidate-origin allowlist: {}",
            cfg.invalidate_origins.join(", ")
        );
    }
    println!("  status           GET  {}", wellknown::STATUS_PATH);
    match cfg.origin_admission {
        None => println!("  origin admission DISABLED (no --origin-max-inflight)"),
        Some(a) => println!(
            "  origin admission {} concurrent, {} queued, {} ms queue wait",
            a.max_inflight,
            a.max_queued,
            a.queue_wait.as_millis()
        ),
    }
    println!();
    println!("try:");
    println!("  curl -i http://{}/article/1", cfg.listen);
    println!("  curl -s http://{}{}", cfg.listen, wellknown::STATUS_PATH);
}
