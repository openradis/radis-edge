//! Command-line / environment configuration for `radis-edge`.
//!
//! Every option is settable both as a long flag and as an environment
//! variable (`RADIS_EDGE_*`), so the same binary is comfortable in a shell
//! and in a container. [`Cli`] is the raw parse result; [`Config`] is the
//! validated form the running edge holds (origin resolved to a socket
//! address, durations as [`Duration`]).

use std::net::{SocketAddr, ToSocketAddrs};
use std::time::Duration;

use clap::{Parser, ValueEnum};
use http::HeaderValue;

/// Raw command-line arguments.
#[derive(Parser, Clone)]
#[command(
    name = "radis-edge",
    version,
    about = "Self-hostable reference edge for the RADIS delivery profile",
    long_about = "radis-edge is a single-instance HTTP reverse proxy and standards-aware \
shared cache. It is the reference *consumer* of the RADIS delivery profile: it honors \
Cache-Control (RFC 9111), CDN-Cache-Control (RFC 9213), Cache-Groups and \
Cache-Group-Invalidation (RFC 9875), reports with Cache-Status (RFC 9211), and exposes the \
profile's out-of-band invalidation endpoint at POST /.well-known/radis/invalidate."
)]
pub struct Cli {
    /// Address to listen on for downstream (client) traffic.
    #[arg(long, env = "RADIS_EDGE_LISTEN", default_value = "127.0.0.1:8080")]
    pub listen: String,

    /// Origin server to forward to, as `host:port`. Plain HTTP only in v0.
    #[arg(long, env = "RADIS_EDGE_ORIGIN", default_value = "127.0.0.1:3000")]
    pub origin: String,

    /// Authoritative public scheme for origin-form requests. Set `https`
    /// when a trusted front proxy terminates TLS. Forwarding headers are not
    /// consulted.
    #[arg(
        long,
        env = "RADIS_EDGE_EXTERNAL_SCHEME",
        value_enum,
        default_value_t = ExternalScheme::Http
    )]
    pub external_scheme: ExternalScheme,

    /// Bearer token authorizing `POST /.well-known/radis/invalidate`.
    ///
    /// When unset the endpoint is not exposed at all (it answers 404), per
    /// delivery-profile §5.4: "an endpoint that cannot yet enforce
    /// authentication MUST NOT be exposed at all."
    #[arg(long, env = "RADIS_EDGE_AUTH_TOKEN", hide_env_values = true)]
    pub auth_token: Option<String>,

    /// A URI origin the authenticated principal may invalidate for.
    /// Repeatable.
    ///
    /// Delivery profile §5.2.1 has a `RADIS-Invalidation-Origin` field name
    /// its own scope, rather than inheriting it from how the request
    /// happened to be addressed; §5.2.2 makes authorization of that named
    /// origin an explicit MUST, because naming removes the accident that
    /// used to do this work implicitly. **Required whenever `--auth-token`
    /// is set**: a consumer that cannot determine what a principal is
    /// authorized for MUST reject rather than assume, so an empty allowlist
    /// with the endpoint otherwise exposed is a startup error, not a
    /// permissive default.
    #[arg(
        long = "invalidate-origin",
        env = "RADIS_EDGE_INVALIDATE_ORIGIN",
        value_delimiter = ','
    )]
    pub invalidate_origin: Vec<String>,

    /// Maximum number of stored responses before least-recently-used
    /// eviction kicks in.
    ///
    /// Counts *responses*, not resources: one URI with five `Vary`
    /// variants is five entries.
    #[arg(long, env = "RADIS_EDGE_MAX_ENTRIES", default_value_t = 10_000)]
    pub max_entries: usize,

    /// Maximum number of `Vary` variants stored under one primary key.
    ///
    /// A per-resource bound in front of the global one: a response that
    /// varies on a high-cardinality field (`User-Agent`, say) would
    /// otherwise be able to evict every other resource with its own
    /// representations before it evicted any of them.
    #[arg(long, env = "RADIS_EDGE_MAX_VARIANTS_PER_KEY", default_value_t = 8)]
    pub max_variants_per_key: usize,

    /// Maximum stored body size in bytes. Larger responses stream through
    /// uncached.
    #[arg(
        long,
        env = "RADIS_EDGE_MAX_BODY_BYTES",
        default_value_t = 8 * 1024 * 1024
    )]
    pub max_body_bytes: usize,

    /// Total cache budget in bytes: stored bodies plus the response
    /// headers, keys, selector values and group names the store owns
    /// alongside them.
    ///
    /// This is the logical cache budget, not a process memory limit: size a
    /// separate process memory limit against it (DEPLOYMENT.md §2).
    /// `--max-entries` is not a byte bound at all. With the
    /// defaults, 10,000 entries of up to 8 MiB each is 80 GiB of entirely
    /// legal bodies, and an origin can fill process memory without ever
    /// breaking a rule. Least-recently-used eviction keeps the store inside
    /// this budget, through the same operation `--max-entries` uses.
    ///
    /// A single response charged more than the whole budget is served and
    /// not stored.
    #[arg(
        long,
        env = "RADIS_EDGE_MAX_CACHE_BYTES",
        default_value_t = DEFAULT_MAX_CACHE_BYTES
    )]
    pub max_cache_bytes: usize,

    /// How long a collapsed request may wait, in milliseconds, in total
    /// across every in-flight origin fetch it is handed to — one deadline,
    /// not one per round. A waiter that reaches this bound is answered `504`
    /// locally; it never forwards while the joined fetch is running.
    #[arg(long, env = "RADIS_EDGE_COLLAPSE_WAIT_MS", default_value_t = 10_000)]
    pub collapse_wait_ms: u64,

    /// Maximum time, in milliseconds, that an origin connect, read, or
    /// write operation may make no progress before it is failed.
    ///
    /// This applies equally to proxied requests, foreground validation,
    /// schema refetches, and background stale-while-revalidate refreshes.
    #[arg(
        long,
        env = "RADIS_EDGE_ORIGIN_IO_TIMEOUT_MS",
        default_value_t = DEFAULT_ORIGIN_IO_TIMEOUT.as_millis() as u64
    )]
    pub origin_io_timeout_ms: u64,

    /// Maximum concurrent origin requests (experimental origin admission).
    ///
    /// Absent means admission is disabled entirely and the edge behaves
    /// exactly as it did before the feature existed. This is opt-in on
    /// purpose: a budget that is guessed wrong is an outage.
    #[arg(long, env = "RADIS_EDGE_ORIGIN_MAX_INFLIGHT")]
    pub origin_max_inflight: Option<usize>,

    /// How many requests may wait for origin capacity. Beyond this the edge
    /// sheds locally rather than parking an unbounded number of tasks.
    ///
    /// Defaults to ten times `--origin-max-inflight`. Requires
    /// `--origin-max-inflight`.
    #[arg(long, env = "RADIS_EDGE_ORIGIN_MAX_QUEUED")]
    pub origin_max_queued: Option<usize>,

    /// How long a request may wait for origin capacity, in milliseconds,
    /// before it is shed.
    ///
    /// Defaults to 2000. Requires `--origin-max-inflight`.
    #[arg(long, env = "RADIS_EDGE_ORIGIN_QUEUE_WAIT_MS")]
    pub origin_queue_wait_ms: Option<u64>,

    /// Worker threads for the proxy service. Defaults to the machine's
    /// available parallelism.
    #[arg(long, env = "RADIS_EDGE_THREADS")]
    pub threads: Option<usize>,
}

/// Default total cache budget: 256 MiB of accounted bytes.
///
/// Chosen from the measured envelope rather than from a round number that
/// looks tidy:
///
/// - the bound it replaces is not one. `--max-entries 10000` ×
///   `--max-body-bytes 8MiB` is 80 GiB of legal bodies before headers,
///   keys, selectors and indexes (internal pre-launch audit, RES-01);
/// - resident memory runs several times the logical footprint under churn.
///   The audit's M1 held a 62.5 MiB live set and reached 212.7 MiB RSS over
///   five replacement rounds — about 3.4× — and did not give it back
///   (RES-02); five-minute `soak.sh --quick` runs against a 48 MiB budget
///   peaked at 6–7×. A 256 MiB budget therefore plans for a container
///   limit in the region of 2 GiB, which is a number an operator can
///   actually write down; `DEPLOYMENT.md` says exactly that;
/// - it is large enough to be a real cache. At the audit's 64 KiB body
///   size it holds about 4,000 representations, and at a more typical few
///   kilobytes it holds tens of thousands — well past the point where hit
///   rate stops being the binding constraint on a single-instance edge.
///
/// It is a default, not a recommendation: an operator who knows their
/// working set and their memory limit should set both bounds deliberately.
pub const DEFAULT_MAX_CACHE_BYTES: usize = 256 * 1024 * 1024;

/// Default waiting-room size, as a multiple of the concurrency budget.
///
/// One order of magnitude more waiters than workers: enough to absorb an
/// ordinary burst without shedding, small enough that the tail of the queue
/// still has a realistic chance of being served before
/// `--origin-queue-wait-ms` expires.
pub const DEFAULT_QUEUE_MULTIPLE: usize = 10;

/// Default queue deadline. Two seconds of standing in a local queue is
/// already a poor experience; past that, saying so is more honest than
/// stalling further.
pub const DEFAULT_QUEUE_WAIT: Duration = Duration::from_millis(2_000);

/// Default maximum idle time for one origin I/O operation.
///
/// Thirty seconds leaves room for an ordinary slow application response
/// while ensuring that a silent origin cannot own an admission permit,
/// single-flight guard, or invalidation fence forever.
pub const DEFAULT_ORIGIN_IO_TIMEOUT: Duration = Duration::from_secs(30);

/// The one authoritative public scheme represented by an edge process.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum ExternalScheme {
    /// Public requests are plain HTTP.
    Http,
    /// Public requests are HTTPS terminated by the trusted front layer.
    Https,
}

impl ExternalScheme {
    /// Lowercase URI scheme spelling.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Http => "http",
            Self::Https => "https",
        }
    }
}

/// Validated origin-admission settings. Present only when the operator
/// asked for admission with `--origin-max-inflight`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OriginAdmission {
    /// Maximum concurrent origin requests.
    pub max_inflight: usize,
    /// Maximum requests waiting for capacity.
    pub max_queued: usize,
    /// Deadline for reaching the front of the queue.
    pub queue_wait: Duration,
}

/// Validated runtime configuration.
#[derive(Clone)]
pub struct Config {
    /// Downstream listen address, as given on the command line.
    pub listen: String,
    /// Resolved origin address.
    pub origin_addr: SocketAddr,
    /// Origin as written, for logs and diagnostics.
    pub origin_raw: String,
    /// Authoritative public scheme used to reconstruct origin-form request
    /// origins behind the trusted front layer.
    pub external_scheme: ExternalScheme,
    /// Bearer token for the out-of-band invalidation endpoint, if any.
    pub auth_token: Option<String>,
    /// Normalized allowlist of origins the authenticated principal may
    /// invalidate for (delivery profile §5.2.2). Required, and non-empty,
    /// whenever `auth_token` is set.
    pub invalidate_origins: Vec<String>,
    /// Cache capacity in stored responses.
    pub max_entries: usize,
    /// Cap on stored representations of any one primary key.
    pub max_variants_per_key: usize,
    /// Largest body this cache will store.
    pub max_body_bytes: usize,
    /// Total accounted-byte budget for the whole store.
    pub max_cache_bytes: usize,
    /// Upper bound on a collapsed request's wait.
    pub collapse_wait: Duration,
    /// Maximum no-progress interval for an origin connect/read/write.
    pub origin_io_timeout: Duration,
    /// Origin concurrency budget, when the operator opted in.
    pub origin_admission: Option<OriginAdmission>,
    /// Worker threads for the proxy service.
    pub threads: usize,
}

impl Config {
    /// Validate a raw [`Cli`] into a [`Config`].
    ///
    /// # Errors
    ///
    /// Returns a human-readable message if `--origin` cannot be resolved to
    /// a socket address, if `--listen` is not parseable, if a numeric limit
    /// is zero, or if an origin-admission queue option was given without
    /// `--origin-max-inflight` to give it meaning.
    pub fn from_cli(cli: Cli) -> Result<Self, String> {
        if cli.max_entries == 0 {
            return Err("--max-entries must be greater than zero".to_string());
        }
        if cli.max_variants_per_key == 0 {
            return Err("--max-variants-per-key must be greater than zero".to_string());
        }
        if cli.max_body_bytes == 0 {
            return Err("--max-body-bytes must be greater than zero".to_string());
        }
        if cli.max_cache_bytes == 0 {
            return Err("--max-cache-bytes must be greater than zero".to_string());
        }
        if cli.threads == Some(0) {
            return Err("--threads must be greater than zero".to_string());
        }
        if cli.origin_io_timeout_ms == 0 {
            return Err("--origin-io-timeout-ms must be greater than zero".to_string());
        }
        // A budget smaller than the per-body cap is legal, and not
        // obviously a mistake: a small edge in front of an origin that
        // occasionally emits large responses wants exactly that shape —
        // stream the big ones, cache the rest. Refusing to start would take
        // that away, so it is a log line and not an error. What it must not
        // be is silent, because the effect (some responses are never
        // stored) looks like a caching bug from the outside.
        if cli.max_cache_bytes < cli.max_body_bytes {
            log::warn!(
                "--max-cache-bytes ({}) is below --max-body-bytes ({}): responses larger than \
                 the whole cache budget will be served but not stored",
                cli.max_cache_bytes,
                cli.max_body_bytes
            );
        }
        let origin_admission = Self::origin_admission(&cli)?;

        // Fail fast on a bad listen address rather than letting pingora
        // panic deep inside service startup.
        let listen_addr = cli
            .listen
            .parse::<SocketAddr>()
            .map_err(|e| format!("--listen {:?} is not a socket address: {e}", cli.listen))?;

        let origin_addr = cli
            .origin
            .to_socket_addrs()
            .map_err(|e| format!("--origin {:?} could not be resolved: {e}", cli.origin))?
            .next()
            .ok_or_else(|| format!("--origin {:?} resolved to no addresses", cli.origin))?;

        if listen_addr.port() == origin_addr.port()
            && (listen_addr.ip() == origin_addr.ip()
                || (listen_addr.ip().is_unspecified() && origin_addr.ip().is_loopback()))
        {
            return Err("--origin must not resolve to the edge listener".into());
        }

        let auth_token = cli.auth_token.filter(|token| !token.is_empty());
        if let Some(token) = &auth_token {
            if token.trim() != token {
                return Err("--auth-token must not have leading or trailing whitespace".into());
            }
            // The request side reads `Authorization` as visible ASCII, so a
            // token outside it could never authenticate anything.
            HeaderValue::try_from(format!("Bearer {token}"))
                .ok()
                .filter(|value| value.to_str().is_ok())
                .ok_or("--auth-token cannot be used as an HTTP bearer credential")?;
        }
        let invalidate_origins = Self::invalidate_origins(
            &cli.invalidate_origin,
            auth_token.is_some(),
            cli.external_scheme,
        )?;

        Ok(Config {
            listen: cli.listen,
            origin_addr,
            origin_raw: cli.origin,
            external_scheme: cli.external_scheme,
            auth_token,
            invalidate_origins,
            max_entries: cli.max_entries,
            max_variants_per_key: cli.max_variants_per_key,
            max_body_bytes: cli.max_body_bytes,
            max_cache_bytes: cli.max_cache_bytes,
            collapse_wait: Duration::from_millis(cli.collapse_wait_ms),
            origin_io_timeout: Duration::from_millis(cli.origin_io_timeout_ms),
            origin_admission,
            threads: cli.threads.unwrap_or_else(|| {
                std::thread::available_parallelism().map_or(1, std::num::NonZeroUsize::get)
            }),
        })
    }

    /// Validate and normalize `--invalidate-origin` into the allowlist
    /// [`decide_invalidate`](crate::wellknown::decide_invalidate) checks
    /// §5.2.2 authorization against.
    ///
    /// An empty allowlist while the endpoint is exposed (`auth_token_set`)
    /// is a startup error, not a permissive default: delivery profile
    /// §5.2.2 says a consumer that cannot determine what a principal is
    /// authorized for MUST reject rather than assume, and an operator who
    /// starts the endpoint without ever naming an authorized origin has
    /// given it nothing to authorize against. This mirrors the edge's
    /// existing "no default-open mode" posture for `--auth-token` itself
    /// (§5.4) — an unset allowlist does not mean "allow anything" any more
    /// than an unset token means "authenticate anyone".
    fn invalidate_origins(
        raw_origins: &[String],
        auth_token_set: bool,
        external_scheme: ExternalScheme,
    ) -> Result<Vec<String>, String> {
        let mut origins = Vec::with_capacity(raw_origins.len());
        for raw in raw_origins {
            let normalized = radis_http::UriOrigin::parse(raw).map_err(|_| {
                format!(
                    "--invalidate-origin {raw:?} is not a serializable URI origin \
                     (expected `scheme://host[:port]`, nothing else)"
                )
            })?;
            // An allowlist entry whose scheme differs from this process's
            // one public scheme can never match anything this cache stores,
            // because every stored origin is reconstructed with
            // `--external-scheme`. In production that is always an operator
            // mistake, and a quiet one: the entry authorizes the
            // invalidation, the fence applies to a namespace holding
            // nothing, and the endpoint answers `204` — which is
            // *conformant* (§5.3.1's condition is vacuously satisfied when
            // nothing is stored) and therefore indistinguishable, from the
            // producer's side, from an invalidation that did real work. The
            // producer's content silently never gets invalidated.
            //
            // This is a warning and not a startup error on purpose, and the
            // reason is worth recording: `bhv-24` requires a consumer to
            // answer `204` to an *authorized* call naming an origin whose
            // scheme does not match anything stored, precisely so that a
            // `204` proves "did not match" rather than "was forbidden".
            // Refusing to start would make this edge unable to pass its own
            // canonical suite. The defect being fixed here was the silence,
            // not the behavior.
            if normalized.scheme() != external_scheme.as_str() {
                log::warn!(
                    "--invalidate-origin {} uses scheme {} but --external-scheme is {}: this \
                     edge reconstructs every stored origin with its one public scheme, so this \
                     entry can never match a stored response. Invalidations naming it will be \
                     authorized, fence nothing, and still answer 204. If a front layer \
                     terminates TLS, set --external-scheme https.",
                    normalized,
                    normalized.scheme(),
                    external_scheme.as_str()
                );
            }
            origins.push(normalized.to_string());
        }
        if auth_token_set && origins.is_empty() {
            return Err(
                "--invalidate-origin is required whenever --auth-token is set: an out-of-band \
                 invalidation endpoint with no configured allowlist cannot authorize any \
                 request naming an origin (delivery profile §5.2.2), so it would have to \
                 assume rather than reject, which is not permitted"
                    .to_string(),
            );
        }
        Ok(origins)
    }

    /// Validate the three origin-admission options into one optional
    /// setting.
    ///
    /// The queue options are **rejected**, not ignored, when
    /// `--origin-max-inflight` is absent. Silently ignoring a queue size an
    /// operator deliberately set would mean their edge is not doing the
    /// thing they configured, and finding that out under load is the worst
    /// possible moment; a startup error costs one restart.
    fn origin_admission(cli: &Cli) -> Result<Option<OriginAdmission>, String> {
        let Some(max_inflight) = cli.origin_max_inflight else {
            if cli.origin_max_queued.is_some() || cli.origin_queue_wait_ms.is_some() {
                return Err(
                    "--origin-max-queued and --origin-queue-wait-ms configure origin admission, \
                     which is only enabled by --origin-max-inflight; set it, or drop them"
                        .to_string(),
                );
            }
            return Ok(None);
        };
        if max_inflight == 0 {
            return Err(
                "--origin-max-inflight must be greater than zero (omit it to disable origin \
                 admission entirely)"
                    .to_string(),
            );
        }
        if max_inflight > tokio::sync::Semaphore::MAX_PERMITS {
            return Err(format!(
                "--origin-max-inflight must not exceed {}",
                tokio::sync::Semaphore::MAX_PERMITS
            ));
        }
        let max_queued = cli
            .origin_max_queued
            .unwrap_or(max_inflight.saturating_mul(DEFAULT_QUEUE_MULTIPLE));
        if max_queued == 0 {
            return Err("--origin-max-queued must be greater than zero".to_string());
        }
        if max_queued > tokio::sync::Semaphore::MAX_PERMITS {
            return Err(format!(
                "--origin-max-queued must not exceed {}",
                tokio::sync::Semaphore::MAX_PERMITS
            ));
        }
        let queue_wait = match cli.origin_queue_wait_ms {
            None => DEFAULT_QUEUE_WAIT,
            Some(0) => return Err("--origin-queue-wait-ms must be greater than zero".to_string()),
            Some(ms) => Duration::from_millis(ms),
        };
        Ok(Some(OriginAdmission {
            max_inflight,
            max_queued,
            queue_wait,
        }))
    }
}

// Configuration is often logged by embedders. Debug must not disclose credentials.
impl std::fmt::Debug for Cli {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Cli")
            .field("listen", &self.listen)
            .field("origin", &self.origin)
            .field("external_scheme", &self.external_scheme)
            .field(
                "auth_token",
                &self.auth_token.as_ref().map(|_| "[REDACTED]"),
            )
            .field("invalidate_origin", &self.invalidate_origin)
            .field("max_entries", &self.max_entries)
            .field("max_variants_per_key", &self.max_variants_per_key)
            .field("max_body_bytes", &self.max_body_bytes)
            .field("max_cache_bytes", &self.max_cache_bytes)
            .field("collapse_wait_ms", &self.collapse_wait_ms)
            .field("origin_io_timeout_ms", &self.origin_io_timeout_ms)
            .field("origin_max_inflight", &self.origin_max_inflight)
            .field("origin_max_queued", &self.origin_max_queued)
            .field("origin_queue_wait_ms", &self.origin_queue_wait_ms)
            .field("threads", &self.threads)
            .finish()
    }
}

impl std::fmt::Debug for Config {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Config")
            .field("listen", &self.listen)
            .field("origin_addr", &self.origin_addr)
            .field("origin_raw", &self.origin_raw)
            .field("external_scheme", &self.external_scheme)
            .field(
                "auth_token",
                &self.auth_token.as_ref().map(|_| "[REDACTED]"),
            )
            .field("invalidate_origins", &self.invalidate_origins)
            .field("max_entries", &self.max_entries)
            .field("max_variants_per_key", &self.max_variants_per_key)
            .field("max_body_bytes", &self.max_body_bytes)
            .field("max_cache_bytes", &self.max_cache_bytes)
            .field("collapse_wait", &self.collapse_wait)
            .field("origin_io_timeout", &self.origin_io_timeout)
            .field("origin_admission", &self.origin_admission)
            .field("threads", &self.threads)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cli() -> Cli {
        Cli {
            listen: "127.0.0.1:8080".into(),
            origin: "127.0.0.1:3000".into(),
            external_scheme: ExternalScheme::Http,
            auth_token: None,
            invalidate_origin: Vec::new(),
            max_entries: 10,
            max_variants_per_key: 8,
            max_body_bytes: 1024,
            max_cache_bytes: 1024 * 1024,
            collapse_wait_ms: 1000,
            origin_io_timeout_ms: DEFAULT_ORIGIN_IO_TIMEOUT.as_millis() as u64,
            origin_max_inflight: None,
            origin_max_queued: None,
            origin_queue_wait_ms: None,
            threads: Some(2),
        }
    }

    #[test]
    fn origin_cannot_point_back_to_the_listener() {
        for listen in ["127.0.0.1:3000", "0.0.0.0:3000"] {
            let mut options = cli();
            options.listen = listen.into();
            options.origin = "127.0.0.1:3000".into();
            assert!(
                Config::from_cli(options)
                    .unwrap_err()
                    .contains("edge listener")
            );
        }
        let mut options = cli();
        options.listen = "127.0.0.1:3001".into();
        options.origin = "127.0.0.1:3000".into();
        assert!(Config::from_cli(options).is_ok());
    }

    #[test]
    fn valid_cli_becomes_config() {
        let cfg = Config::from_cli(cli()).expect("valid");
        assert_eq!(cfg.origin_addr.port(), 3000);
        assert_eq!(cfg.collapse_wait, Duration::from_millis(1000));
        assert_eq!(cfg.threads, 2);
        assert_eq!(cfg.external_scheme, ExternalScheme::Http);
    }

    #[test]
    fn empty_auth_token_is_treated_as_absent() {
        let mut c = cli();
        c.auth_token = Some(String::new());
        assert!(Config::from_cli(c).unwrap().auth_token.is_none());
    }

    #[test]
    fn an_unusable_auth_token_is_rejected_at_startup_without_echoing_it() {
        for token in [" secret-left", "secret-right ", "secret\nsecond-line"] {
            let mut c = cli();
            c.auth_token = Some(token.to_owned());
            let error = Config::from_cli(c).unwrap_err();
            assert!(error.contains("--auth-token"), "{error}");
            assert!(!error.contains(token), "the credential leaked: {error}");
        }
    }

    #[test]
    fn a_token_no_request_could_present_is_rejected_at_startup() {
        // Requests are authenticated from a visible-ASCII `Authorization`
        // value (`headers::single_field`); obs-text in the configured token
        // would expose an endpoint that answers 401 to every caller.
        let mut c = cli();
        c.auth_token = Some("synthetic-secret-\u{e9}".to_owned());
        c.invalidate_origin = vec!["http://shop.example".to_string()];
        let error = Config::from_cli(c).unwrap_err();
        assert!(error.contains("--auth-token"), "{error}");
        assert!(
            !error.contains("synthetic-secret"),
            "the credential leaked: {error}"
        );

        let mut c = cli();
        c.auth_token = Some("synthetic-secret-e".to_owned());
        c.invalidate_origin = vec!["http://shop.example".to_string()];
        assert!(
            Config::from_cli(c).is_ok(),
            "control: an ASCII token is usable"
        );
    }

    #[test]
    fn an_auth_token_with_no_invalidate_origin_allowlist_is_rejected_at_startup() {
        // §5.2.2: an endpoint that cannot determine what a principal is
        // authorized for MUST reject rather than assume. An operator who
        // exposes the endpoint (sets --auth-token) without ever naming an
        // authorized origin has given it nothing to authorize against, so
        // this is a startup error rather than a permissive "allow nothing
        // silently, forever" default.
        let mut c = cli();
        c.auth_token = Some("tok".to_string());
        let error = Config::from_cli(c).unwrap_err();
        assert!(error.contains("--invalidate-origin"), "{error}");
    }

    #[test]
    fn an_auth_token_with_an_invalidate_origin_allowlist_validates() {
        let mut c = cli();
        c.auth_token = Some("tok".to_string());
        c.external_scheme = ExternalScheme::Https;
        c.invalidate_origin = vec!["https://shop.example".to_string()];
        let cfg = Config::from_cli(c).expect("valid");
        assert_eq!(cfg.invalidate_origins, ["https://shop.example"]);
    }

    #[test]
    fn invalidate_origin_is_optional_without_an_auth_token() {
        // No token means the endpoint is not exposed at all (§5.4); an
        // allowlist for an endpoint that does not exist is not required.
        let cfg = Config::from_cli(cli()).expect("valid");
        assert!(cfg.invalidate_origins.is_empty());
    }

    #[test]
    fn invalidate_origin_entries_are_normalized() {
        let mut c = cli();
        c.auth_token = Some("tok".to_string());
        c.external_scheme = ExternalScheme::Https;
        c.invalidate_origin = vec!["https://Shop.Example:443".to_string()];
        let cfg = Config::from_cli(c).expect("valid");
        assert_eq!(cfg.invalidate_origins, ["https://shop.example"]);
    }

    #[test]
    fn invalidate_origin_repeats_and_accumulates() {
        let mut c = cli();
        c.auth_token = Some("tok".to_string());
        c.external_scheme = ExternalScheme::Https;
        c.invalidate_origin = vec![
            "https://shop.example".to_string(),
            "https://admin.shop.example".to_string(),
        ];
        let cfg = Config::from_cli(c).expect("valid");
        assert_eq!(
            cfg.invalidate_origins,
            ["https://shop.example", "https://admin.shop.example"]
        );
    }

    #[test]
    fn an_allowlist_scheme_that_cannot_match_the_public_scheme_still_starts() {
        // Reproduced live: an edge behind a TLS terminator, left at the
        // default `--external-scheme http`, stored responses under
        // `http://shop.example` and then accepted an invalidation naming
        // `https://shop.example` — authorized, fencing an empty namespace,
        // answering 204, and continuing to serve the stale response. The
        // producer cannot tell that from a real invalidation.
        //
        // It is nonetheless NOT a startup error, and this test exists to
        // stop someone (including a later version of me) from "fixing" it
        // into one: `bhv-24` requires exactly this configuration in order
        // to prove that a 204 on a non-matching origin means "did not
        // match" rather than "was forbidden". Making it fatal would make
        // the reference edge fail the canonical suite. The operator-facing
        // remedy is the warning emitted alongside, plus DEPLOYMENT.md.
        let mut c = cli();
        c.auth_token = Some("tok".to_string());
        c.external_scheme = ExternalScheme::Http;
        c.invalidate_origin = vec!["https://shop.example".to_string()];
        let cfg = Config::from_cli(c).expect("must start: bhv-24 depends on this shape");
        assert_eq!(cfg.invalidate_origins, ["https://shop.example"]);
    }

    #[test]
    fn an_allowlist_matching_the_public_scheme_is_accepted() {
        // The precondition that makes the test above mean something: the
        // same allowlist entry is fine once the schemes agree.
        let mut c = cli();
        c.auth_token = Some("tok".to_string());
        c.external_scheme = ExternalScheme::Https;
        c.invalidate_origin = vec!["https://shop.example".to_string()];
        let cfg = Config::from_cli(c).expect("consistent scheme and allowlist");
        assert_eq!(cfg.invalidate_origins, ["https://shop.example"]);
    }

    #[test]
    fn a_malformed_invalidate_origin_is_rejected_at_startup() {
        for bad in ["shop.example", "https://shop.example/path", "not a uri"] {
            let mut c = cli();
            c.external_scheme = ExternalScheme::Https;
            c.auth_token = Some("tok".to_string());
            c.invalidate_origin = vec![bad.to_string()];
            let error = Config::from_cli(c).unwrap_err();
            assert!(error.contains("--invalidate-origin"), "{bad:?}: {error}");
        }
    }

    #[test]
    fn documented_tls_envelopes_preserve_authority_and_set_the_external_scheme() {
        let deployment = include_str!("../DEPLOYMENT.md");
        assert_eq!(
            deployment
                .matches("proxy_set_header Host $http_host;")
                .count(),
            2,
            "both NGINX proxy locations must preserve the public authority"
        );
        assert!(deployment.contains("--external-scheme https"));
        assert!(deployment.contains("HAProxy preserves Host by default"));
    }

    #[test]
    fn zero_limits_are_rejected() {
        let mut c = cli();
        c.max_entries = 0;
        assert!(Config::from_cli(c).is_err());

        let mut c = cli();
        c.max_body_bytes = 0;
        assert!(Config::from_cli(c).is_err());

        let mut c = cli();
        c.max_variants_per_key = 0;
        assert!(Config::from_cli(c).is_err());

        let mut c = cli();
        c.max_cache_bytes = 0;
        assert!(Config::from_cli(c).is_err());
    }

    #[test]
    fn zero_worker_threads_are_rejected_before_pingora_startup() {
        let mut c = cli();
        c.threads = Some(0);
        assert_eq!(
            Config::from_cli(c).unwrap_err(),
            "--threads must be greater than zero"
        );
    }

    #[test]
    fn origin_io_timeout_is_nonzero_and_has_a_documented_default() {
        use clap::Parser;

        let parsed = Cli::try_parse_from(["radis-edge"]).expect("defaults parse");
        assert_eq!(
            parsed.origin_io_timeout_ms,
            DEFAULT_ORIGIN_IO_TIMEOUT.as_millis() as u64
        );
        assert_eq!(
            Config::from_cli(parsed).unwrap().origin_io_timeout,
            DEFAULT_ORIGIN_IO_TIMEOUT
        );

        let mut c = cli();
        c.origin_io_timeout_ms = 0;
        assert_eq!(
            Config::from_cli(c).unwrap_err(),
            "--origin-io-timeout-ms must be greater than zero"
        );
    }

    #[test]
    fn the_variant_cap_has_a_documented_default() {
        assert_eq!(Config::from_cli(cli()).unwrap().max_variants_per_key, 8);
    }

    #[test]
    fn the_byte_budget_has_a_documented_default() {
        use clap::Parser;
        let parsed = Cli::try_parse_from(["radis-edge"]).expect("defaults parse");
        assert_eq!(parsed.max_cache_bytes, 256 * 1024 * 1024);
        assert_eq!(parsed.max_cache_bytes, DEFAULT_MAX_CACHE_BYTES);
    }

    #[test]
    fn a_budget_below_the_body_cap_is_a_warning_not_a_refusal() {
        // Streaming the occasional large response while caching everything
        // else is a deliberate shape, not a misconfiguration to reject.
        let mut c = cli();
        c.max_cache_bytes = 512;
        c.max_body_bytes = 4096;
        let cfg = Config::from_cli(c).expect("legal, if unusual");
        assert_eq!(cfg.max_cache_bytes, 512);
        assert_eq!(cfg.max_body_bytes, 4096);
    }

    #[test]
    fn bad_listen_address_is_rejected() {
        let mut c = cli();
        c.listen = "not-an-address".into();
        assert!(Config::from_cli(c).is_err());
    }

    #[test]
    fn origin_admission_is_absent_unless_asked_for() {
        assert_eq!(Config::from_cli(cli()).unwrap().origin_admission, None);
    }

    #[test]
    fn origin_admission_fills_in_documented_defaults() {
        let mut c = cli();
        c.origin_max_inflight = Some(4);
        let admission = Config::from_cli(c).unwrap().origin_admission.unwrap();
        assert_eq!(admission.max_inflight, 4);
        assert_eq!(admission.max_queued, 40, "ten times the budget");
        assert_eq!(admission.queue_wait, Duration::from_millis(2000));
    }

    #[test]
    fn explicit_origin_admission_values_are_kept() {
        let mut c = cli();
        c.origin_max_inflight = Some(2);
        c.origin_max_queued = Some(3);
        c.origin_queue_wait_ms = Some(150);
        let admission = Config::from_cli(c).unwrap().origin_admission.unwrap();
        assert_eq!(admission.max_inflight, 2);
        assert_eq!(admission.max_queued, 3);
        assert_eq!(admission.queue_wait, Duration::from_millis(150));
    }

    #[test]
    fn zero_origin_admission_limits_are_rejected() {
        for (inflight, queued, wait) in [
            (Some(0), None, None),
            (Some(2), Some(0), None),
            (Some(2), None, Some(0)),
        ] {
            let mut c = cli();
            c.origin_max_inflight = inflight;
            c.origin_max_queued = queued;
            c.origin_queue_wait_ms = wait;
            assert!(
                Config::from_cli(c).is_err(),
                "{inflight:?}/{queued:?}/{wait:?} must not validate"
            );
        }
    }

    #[test]
    fn origin_admission_limits_above_tokios_capacity_are_rejected() {
        let too_many = tokio::sync::Semaphore::MAX_PERMITS + 1;

        let mut c = cli();
        c.origin_max_inflight = Some(too_many);
        assert!(
            Config::from_cli(c)
                .unwrap_err()
                .contains("--origin-max-inflight")
        );

        let mut c = cli();
        c.origin_max_inflight = Some(1);
        c.origin_max_queued = Some(too_many);
        assert!(
            Config::from_cli(c)
                .unwrap_err()
                .contains("--origin-max-queued")
        );

        // The computed ten-times default is bounded too, rather than being
        // allowed to reach `Semaphore::new` and panic at startup.
        let mut c = cli();
        c.origin_max_inflight = Some(tokio::sync::Semaphore::MAX_PERMITS / 2);
        assert!(
            Config::from_cli(c)
                .unwrap_err()
                .contains("--origin-max-queued")
        );
    }

    #[test]
    fn queue_options_without_a_budget_are_rejected_not_ignored() {
        let mut c = cli();
        c.origin_max_queued = Some(10);
        let err = Config::from_cli(c).expect_err("must not validate");
        assert!(err.contains("--origin-max-inflight"), "got {err:?}");

        let mut c = cli();
        c.origin_queue_wait_ms = Some(10);
        assert!(Config::from_cli(c).is_err());
    }

    #[test]
    fn cli_definition_is_valid() {
        use clap::CommandFactory;
        Cli::command().debug_assert();
    }
}
