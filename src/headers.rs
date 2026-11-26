//! Turning an origin response's header block into something safe to store
//! and replay, and reading the profile's group header off it.

use std::time::{Duration, Instant, SystemTime};

use http::{HeaderMap, HeaderName, HeaderValue};
use radis_core::Group;
use radis_http::parse_cache_groups;

/// Decode `Age`, including the list-shaped form intermediaries can create
/// when field lines are combined (RFC 9111 §5.1).
fn age_seconds(headers: &HeaderMap) -> Option<u64> {
    let first_line = headers.get_all(http::header::AGE).iter().next()?;
    let first_member = first_line.to_str().ok()?.split(',').next()?;
    parse_delta_seconds(first_member)
}

/// Age sampled at receipt of response headers, shared by full and 304 paths.
#[derive(Debug)]
pub(crate) struct ResponseAge {
    received: Instant,
    corrected_initial: Duration,
}

impl ResponseAge {
    pub(crate) fn new(
        headers: &HeaderMap,
        sent: Instant,
        received: Instant,
        wall: SystemTime,
    ) -> Self {
        let age = age_seconds(headers).map_or(Duration::ZERO, Duration::from_secs);
        let apparent = headers
            .get(http::header::DATE)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| httpdate::parse_http_date(v).ok())
            .and_then(|date| wall.duration_since(date).ok())
            .unwrap_or_default();
        Self {
            received,
            corrected_initial: apparent
                .max(age.saturating_add(received.saturating_duration_since(sent))),
        }
    }

    pub(crate) fn at(&self, now: Instant) -> Duration {
        self.corrected_initial
            .saturating_add(now.saturating_duration_since(self.received))
    }
}

/// `Cache-Groups`, RFC 9875 (delivery profile §3.3.1).
pub const CACHE_GROUPS: &str = "cache-groups";
/// `Cache-Group-Invalidation`, RFC 9875 (delivery profile §3.3.2).
pub const CACHE_GROUP_INVALIDATION: &str = "cache-group-invalidation";
/// `RADIS-Invalidation-Origin`, this profile's own field (delivery profile
/// §5.2.1). An `sf-string` `Item`, not a `List` like the two fields above —
/// repeated field lines are therefore read with [`single_field`], the same
/// discipline `Authorization` gets and for the same reason (see that
/// function's docs).
pub const RADIS_INVALIDATION_ORIGIN: &str = "radis-invalidation-origin";
/// `Cache-Status`, RFC 9211.
pub const CACHE_STATUS: &str = "cache-status";

/// Fields that describe a single hop and must never be replayed from store
/// (RFC 9110 §7.6.1).
const HOP_BY_HOP: &[&str] = &[
    "connection",
    "proxy-connection",
    "keep-alive",
    "proxy-authenticate",
    "proxy-authentication-info",
    "proxy-authorization",
    "te",
    "trailer",
    "transfer-encoding",
    "upgrade",
];

/// Is `name` (lowercase) a field that describes a single hop?
///
/// Exposed because more than one rule depends on the same list: these
/// fields are never stored or usable as a `Vary` selector (see
/// [`vary`](crate::vary)). Streaming exchanges establish their own framing.
#[must_use]
pub fn is_hop_by_hop(name: &str) -> bool {
    HOP_BY_HOP.contains(&name)
}

/// Prepare an origin response's headers for storage.
///
/// Returns the cleaned header block and the age the response already had
/// when it arrived (its `Age` field, RFC 9111 §4.2.3).
///
/// Removed: hop-by-hop fields, anything the response's own `Connection`
/// field nominates, `Age` (recomputed on every replay), and — unless the entry is a `HEAD` —
/// `Content-Length`, which is recomputed from the stored body.
#[must_use]
pub fn prepare_for_storage(src: &HeaderMap, is_head: bool) -> (HeaderMap, Duration) {
    let connection_nominated = connection_nominated(src);

    let initial_age = age_seconds(src).map_or(Duration::ZERO, Duration::from_secs);

    let mut out = HeaderMap::with_capacity(src.len());
    for (name, value) in src {
        let lower = name.as_str();
        if is_hop_by_hop(lower)
            || connection_nominated.iter().any(|n| n == lower)
            || lower == "age"
            || (!is_head && lower == "content-length")
        {
            continue;
        }
        out.append(name.clone(), value.clone());
    }
    (out, initial_age)
}

/// RFC 9111 §1.2.2: decimal overflow is a large duration, not missing
/// freshness metadata. Invalid syntax remains distinct from overflow.
pub(crate) fn parse_delta_seconds(value: &str) -> Option<u64> {
    let value = value.trim();
    if value.is_empty() || !value.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    Some(value.bytes().fold(0u64, |seconds, digit| {
        seconds
            .saturating_mul(10)
            .saturating_add(u64::from(digit - b'0'))
    }))
}

/// The field names a message's own `Connection` field nominates as
/// single-hop (RFC 9110 §7.6.1), lowercased.
fn connection_nominated(src: &HeaderMap) -> Vec<String> {
    let mut names: Vec<String> = Vec::new();
    for value in src.get_all(http::header::CONNECTION) {
        {
            let text = String::from_utf8_lossy(value.as_bytes());
            for name in text.split(',') {
                let name = name.trim();
                if !name.is_empty() {
                    names.push(name.to_ascii_lowercase());
                }
            }
        }
    }
    names
}

/// Copy a header block, dropping everything that describes a single hop.
///
/// Unlike [`prepare_for_storage`] this keeps `Age`, `Content-Length` and
/// every other end-to-end field intact: it is for messages being *relayed*
/// rather than stored — the conditional request an edge synthesizes from a
/// client's request, and the response it relays back when validation
/// produced a new representation.
#[must_use]
pub fn without_hop_by_hop(src: &HeaderMap) -> HeaderMap {
    let nominated = connection_nominated(src);
    let mut out = HeaderMap::with_capacity(src.len());
    for (name, value) in src {
        let lower = name.as_str();
        if is_hop_by_hop(lower) || nominated.iter().any(|n| n == lower) {
            continue;
        }
        out.append(name.clone(), value.clone());
    }
    out
}

/// Remove peer-specific fields at a streaming proxy boundary.
///
/// Pingora has already parsed the incoming message and selected framing for
/// the outgoing stream. Retain that framing even if a peer nominated it in
/// `Connection`: removing it here could truncate a request body or leave a
/// response without a boundary. Transfer coding describes the new hop's
/// streamed body; the peer's other connection options are never forwarded.
pub(crate) fn fields_to_remove_on_forward(src: &HeaderMap) -> Vec<HeaderName> {
    let nominated = connection_nominated(src);
    src.keys()
        .filter(|name| {
            !matches!(name.as_str(), "content-length" | "transfer-encoding")
                && (is_hop_by_hop(name.as_str()) || nominated.iter().any(|n| n == name.as_str()))
        })
        .cloned()
        .collect()
}

/// The outcome of reading `Cache-Groups` off a response.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Groups {
    /// No `Cache-Groups` field: the response declares no membership.
    None,
    /// Well-formed membership.
    Declared(Vec<String>),
    /// The field was present but malformed. Delivery profile §3.3.1 rule 1
    /// forbids partial recovery, and a cache that cannot understand a
    /// response's invalidation lifecycle must not hold it, so the caller
    /// declines to store.
    Malformed(String),
}

/// Read `Cache-Groups` from a response header block.
///
/// Multiple field lines are combined with `", "` before parsing, per
/// RFC 9110 §5.3 — a Structured Fields List may legitimately arrive split
/// across lines.
#[must_use]
pub fn read_cache_groups(headers: &HeaderMap) -> Groups {
    read_group_list(headers, CACHE_GROUPS)
}

/// Read `Cache-Group-Invalidation` from a response header block, for the
/// piggybacked binding (RFC 9875, delivery profile §3.3.2).
#[must_use]
pub fn read_cache_group_invalidation(headers: &HeaderMap) -> Groups {
    read_group_list(headers, CACHE_GROUP_INVALIDATION)
}

fn read_group_list(headers: &HeaderMap, name: &str) -> Groups {
    if !headers.contains_key(name) {
        return Groups::None;
    }
    let mut combined = String::new();
    for value in headers.get_all(name) {
        let Ok(text) = value.to_str() else {
            return Groups::Malformed("field value is not ASCII".to_string());
        };
        if !combined.is_empty() {
            combined.push_str(", ");
        }
        combined.push_str(text);
    }
    match parse_cache_groups(&combined) {
        Ok(groups) => Groups::Declared(groups.iter().map(|g| g.as_str().to_string()).collect()),
        Err(e) => Groups::Malformed(e.to_string()),
    }
}

/// Join every line of a repeated header field into one comma-separated
/// value, or `None` if the field is absent (RFC 9110 §5.3).
///
/// A line that is not valid ASCII yields a value that will fail Structured
/// Fields parsing downstream, which is the correct outcome: it is malformed
/// input, not absent input.
#[must_use]
pub fn combined_field(headers: &HeaderMap, name: &str) -> Option<String> {
    if !headers.contains_key(name) {
        return None;
    }
    let mut combined = String::new();
    for value in headers.get_all(name) {
        if !combined.is_empty() {
            combined.push_str(", ");
        }
        combined.push_str(value.to_str().unwrap_or("\u{fffd}"));
    }
    Some(combined)
}

/// Read a field that must never be combined across repeated lines: `Some`
/// only when `name` appears exactly once, `None` if it is absent *or*
/// repeated.
///
/// `Authorization` is not list-valued (unlike `Cache-Group-Invalidation`,
/// which [`combined_field`] exists for) — RFC 9110 §5.3's combining rule
/// only applies to fields the grammar defines as a list. Two or more
/// `Authorization` lines is not "the credential, twice"; it is ambiguous,
/// and a front proxy that forwarded a different line than the one it
/// authenticated would otherwise turn that ambiguity into a
/// credential-confusion boundary — the same reasoning `radis-sync`
/// applies in its inbound `invalidate` handler. A line that is not valid
/// ASCII is treated the same as a
/// second line: not a usable single credential.
#[must_use]
pub fn single_field<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    let mut values = headers.get_all(name).iter();
    match (values.next(), values.next()) {
        (Some(value), None) => value.to_str().ok(),
        (None, _) | (Some(_), Some(_)) => None,
    }
}

/// Convert typed groups into the plain strings the store indexes by.
///
/// Group names are opaque byte strings on the wire (delivery profile
/// §3.3.3); the typed [`Group`] exists to centralize *construction*, and
/// carries no extra meaning once it reaches the index.
#[must_use]
pub fn group_names(groups: &[Group]) -> Vec<String> {
    groups.iter().map(|g| g.as_str().to_string()).collect()
}

/// Build a `HeaderValue` from a string, falling back to nothing rather than
/// panicking. Used on paths where a bad value is a bug, not a request
/// failure.
#[must_use]
pub fn header_value(s: &str) -> Option<HeaderValue> {
    HeaderValue::from_str(s).ok()
}

/// Parse a header name, for the few places a dynamic name is needed.
#[must_use]
pub fn header_name(s: &str) -> Option<HeaderName> {
    HeaderName::from_bytes(s.as_bytes()).ok()
}

/// Normalize obsolete response folding before parsing or forwarding any field.
/// Reject other embedded CR/LF instead of letting unchecked parser values escape.
pub(crate) fn normalize_response(
    response: &mut pingora::http::ResponseHeader,
) -> pingora::Result<()> {
    let mut replacements = Vec::new();
    for name in response.headers.keys() {
        if !response
            .headers
            .get_all(name)
            .iter()
            .any(|value| value.as_bytes().iter().any(|b| matches!(b, b'\r' | b'\n')))
        {
            continue;
        }
        let mut values = Vec::new();
        for value in response.headers.get_all(name) {
            let bytes = value.as_bytes();
            let mut out = Vec::with_capacity(bytes.len());
            let mut i = 0;
            while i < bytes.len() {
                if bytes[i..].starts_with(b"\r\n")
                    && bytes.get(i + 2).is_some_and(|b| matches!(b, b' ' | b'\t'))
                {
                    out.push(b' ');
                    i += 2;
                    while bytes.get(i).is_some_and(|b| matches!(b, b' ' | b'\t')) {
                        i += 1;
                    }
                } else {
                    out.push(bytes[i]);
                    i += 1;
                }
            }
            values.push(HeaderValue::from_bytes(&out).map_err(|_| {
                pingora::Error::explain(
                    pingora::ErrorType::HTTPStatus(502),
                    "invalid origin field value",
                )
            })?);
        }
        replacements.push((name.clone(), values));
    }
    for (name, values) in replacements {
        response.remove_header(&name);
        for value in values {
            response.append_header(name.clone(), value)?;
        }
    }
    validate_framing(&response.headers).map_err(|_| {
        pingora::Error::explain(
            pingora::ErrorType::HTTPStatus(502),
            "unsupported or invalid origin framing",
        )
    })
}

/// Only chunked transfer framing is decoded by the transport. Never remove an
/// additional coding and replay its encoded bytes as representation content.
/// Errors distinguish malformed Content-Length (400) from unsupported coding (501).
pub(crate) fn validate_framing(headers: &HeaderMap) -> Result<(), u16> {
    for value in headers.get_all(http::header::CONTENT_LENGTH) {
        let bytes = value.as_bytes().trim_ascii();
        if bytes.is_empty()
            || !bytes.iter().all(u8::is_ascii_digit)
            || std::str::from_utf8(bytes)
                .ok()
                .and_then(|s| s.parse::<u64>().ok())
                .is_none()
        {
            return Err(400);
        }
    }
    let mut codings = headers.get_all(http::header::TRANSFER_ENCODING).iter();
    if let Some(value) = codings.next()
        && (codings.next().is_some()
            || !value
                .as_bytes()
                .trim_ascii()
                .eq_ignore_ascii_case(b"chunked"))
    {
        return Err(501);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn second_truncated_date_can_exhaust_a_one_second_lifetime_on_receipt() {
        let mut headers = HeaderMap::new();
        let second = SystemTime::UNIX_EPOCH + Duration::from_secs(1_000_000);
        headers.insert("date", httpdate::fmt_http_date(second).parse().unwrap());
        let sent = Instant::now();
        let received = sent + Duration::from_millis(20);
        let age = ResponseAge::new(
            &headers,
            sent,
            received,
            second + Duration::from_millis(1010),
        );
        assert!(age.at(received) >= Duration::from_secs(1));
        assert!(age.at(received) < Duration::from_secs(4));
    }

    #[test]
    fn corrected_age_includes_date_delay_and_residence() {
        let sent = Instant::now();
        let received = sent + Duration::from_secs(5);
        let wall = SystemTime::UNIX_EPOCH + Duration::from_secs(1_000_000);
        for (date_offset, expected) in [(40, 47), (10, 42)] {
            let date = httpdate::fmt_http_date(wall - Duration::from_secs(date_offset));
            let h = headers(&[("age", "30"), ("date", &date)]);
            let age = ResponseAge::new(&h, sent, received, wall);
            assert_eq!(
                age.at(received + Duration::from_secs(7)),
                Duration::from_secs(expected)
            );
        }
        let future = httpdate::fmt_http_date(wall + Duration::from_secs(100));
        let age = ResponseAge::new(&headers(&[("date", &future)]), sent, received, wall);
        assert_eq!(age.at(received), Duration::from_secs(5));
        let age = ResponseAge::new(
            &headers(&[("age", &u64::MAX.to_string())]),
            sent,
            received,
            wall,
        );
        assert_eq!(age.at(received + Duration::from_secs(7)), Duration::MAX);
    }

    #[test]
    fn a_list_based_age_uses_its_first_member_on_both_storage_paths() {
        // RFC 9111 §5.1: Age is singleton, but a cache that receives a
        // list-based value uses its first member and discards the rest.
        let h = headers(&[("age", "30, 999")]);
        assert_eq!(prepare_for_storage(&h, false).1, Duration::from_secs(30));

        let now = Instant::now();
        let age = ResponseAge::new(&h, now, now, SystemTime::UNIX_EPOCH);
        assert_eq!(age.at(now), Duration::from_secs(30));
    }

    fn headers(pairs: &[(&str, &str)]) -> HeaderMap {
        let mut h = HeaderMap::new();
        for (k, v) in pairs {
            h.append(header_name(k).unwrap(), header_value(v).unwrap());
        }
        h
    }

    fn names(h: &HeaderMap) -> Vec<String> {
        let mut v: Vec<String> = h.keys().map(|k| k.as_str().to_string()).collect();
        v.sort();
        v
    }

    #[test]
    fn hop_by_hop_fields_are_dropped() {
        let (out, _) = prepare_for_storage(
            &headers(&[
                ("content-type", "text/html"),
                ("transfer-encoding", "chunked"),
                ("keep-alive", "timeout=5"),
                ("upgrade", "h2c"),
            ]),
            false,
        );
        assert_eq!(names(&out), ["content-type"]);
    }

    #[test]
    fn fields_nominated_by_connection_are_dropped_too() {
        let (out, _) = prepare_for_storage(
            &headers(&[
                ("connection", "X-Hop, X-Other"),
                ("x-hop", "1"),
                ("x-other", "2"),
                ("x-keep", "3"),
            ]),
            false,
        );
        assert_eq!(names(&out), ["x-keep"]);
    }

    #[test]
    fn age_is_extracted_and_removed() {
        let (out, age) = prepare_for_storage(&headers(&[("age", "17"), ("etag", "\"a\"")]), false);
        assert_eq!(age, Duration::from_secs(17));
        assert_eq!(names(&out), ["etag"]);
    }

    #[test]
    fn a_nonsense_age_is_treated_as_zero() {
        let (_, age) = prepare_for_storage(&headers(&[("age", "later")]), false);
        assert_eq!(age, Duration::ZERO);
    }

    #[test]
    fn decimal_overflow_is_saturated_not_discarded() {
        for value in [
            "18446744073709551615",
            "18446744073709551616",
            "999999999999999999999999999999",
        ] {
            let (_, age) = prepare_for_storage(&headers(&[("age", value)]), false);
            assert_eq!(age, Duration::from_secs(u64::MAX), "{value}");
        }
        assert_eq!(
            parse_delta_seconds("00000000000000000000000000042"),
            Some(42)
        );
        for value in ["", "+1", "-1", "1.5", "999999999999999999999x"] {
            assert_eq!(parse_delta_seconds(value), None, "{value}");
        }
    }

    #[test]
    fn received_cache_status_is_preserved_for_the_chain() {
        let (out, _) = prepare_for_storage(&headers(&[("cache-status", "radis-edge; hit")]), false);
        assert_eq!(out.get("cache-status").unwrap(), "radis-edge; hit");
    }

    #[test]
    fn content_length_is_dropped_for_bodies_but_kept_for_head() {
        let src = headers(&[("content-length", "42")]);
        assert!(prepare_for_storage(&src, false).0.is_empty());
        assert_eq!(
            names(&prepare_for_storage(&src, true).0),
            ["content-length"]
        );
    }

    #[test]
    fn repeated_fields_survive_as_repeated_fields() {
        let (out, _) = prepare_for_storage(&headers(&[("link", "<a>"), ("link", "<b>")]), false);
        assert_eq!(out.get_all("link").iter().count(), 2);
    }

    #[test]
    fn relayed_headers_lose_only_the_single_hop_ones() {
        let out = without_hop_by_hop(&headers(&[
            ("content-type", "text/html"),
            ("content-length", "42"),
            ("age", "17"),
            ("connection", "X-Hop"),
            ("x-hop", "1"),
            ("transfer-encoding", "chunked"),
        ]));
        assert_eq!(names(&out), ["age", "content-length", "content-type"]);
    }

    #[test]
    fn absent_cache_groups_is_none_not_an_error() {
        assert_eq!(read_cache_groups(&headers(&[])), Groups::None);
    }

    #[test]
    fn well_formed_cache_groups_parse_in_order() {
        assert_eq!(
            read_cache_groups(&headers(&[(
                "cache-groups",
                "\"article:42\", \"articles:index\""
            )])),
            Groups::Declared(vec!["article:42".into(), "articles:index".into()])
        );
    }

    #[test]
    fn split_field_lines_are_combined_before_parsing() {
        assert_eq!(
            read_cache_groups(&headers(&[
                ("cache-groups", "\"a\""),
                ("cache-groups", "\"b\""),
            ])),
            Groups::Declared(vec!["a".into(), "b".into()])
        );
    }

    #[test]
    fn malformed_cache_groups_are_rejected_in_full() {
        for bad in ["article:42", "\"a\",", "", "\"unterminated"] {
            assert!(
                matches!(
                    read_cache_groups(&headers(&[("cache-groups", bad)])),
                    Groups::Malformed(_)
                ),
                "{bad:?} must be rejected"
            );
        }
    }

    #[test]
    fn invalidation_shares_the_grammar() {
        assert_eq!(
            read_cache_group_invalidation(&headers(&[(
                "cache-group-invalidation",
                "\"article:42\""
            )])),
            Groups::Declared(vec!["article:42".into()])
        );
    }

    #[test]
    fn thirty_two_groups_of_thirty_two_octets_parse() {
        // delivery profile §3.3.4 compliance floor.
        let names: Vec<String> = (0..32).map(|i| format!("app:entity:{i:021}")).collect();
        let raw = names
            .iter()
            .map(|n| format!("\"{n}\""))
            .collect::<Vec<_>>()
            .join(", ");
        assert_eq!(
            read_cache_groups(&headers(&[("cache-groups", &raw)])),
            Groups::Declared(names)
        );
    }

    #[test]
    fn single_field_reads_exactly_one_line() {
        assert_eq!(
            single_field(
                &headers(&[("authorization", "Bearer tok")]),
                "authorization"
            ),
            Some("Bearer tok")
        );
    }

    #[test]
    fn single_field_is_absent_when_the_field_is_absent() {
        assert_eq!(single_field(&headers(&[]), "authorization"), None);
    }

    #[test]
    fn two_repeated_lines_are_not_combined_but_refused_even_when_identical() {
        // Unlike `combined_field`, which RFC 9110 §5.3 requires for a
        // list-valued field, `Authorization` is not list-valued: a second
        // line — even a byte-identical one — must not be treated as "the
        // same credential, confirmed twice."
        assert_eq!(
            single_field(
                &headers(&[
                    ("authorization", "Bearer tok"),
                    ("authorization", "Bearer tok"),
                ]),
                "authorization"
            ),
            None
        );
        assert_eq!(
            single_field(
                &headers(&[("authorization", "Bearer a"), ("authorization", "Bearer b")]),
                "authorization"
            ),
            None
        );
    }
}
