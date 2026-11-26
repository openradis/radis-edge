//! The two endpoints the edge answers itself, and never proxies.
//!
//! - `GET /.well-known/radis/status` — unauthenticated counters, the
//!   contract the demo tooling reads.
//! - `POST /.well-known/radis/invalidate` — the delivery profile's
//!   out-of-band invalidation binding (§5).
//!
//! Everything here is decision logic returning a value; the socket work
//! lives in [`crate::proxy`]. That split is deliberate: §5.3's status codes
//! and §5.4's "there is no default-open mode" are exactly the rules worth
//! testing without a server.

use radis_core::Group;
use radis_http::{parse_cache_group_invalidation, parse_invalidation_origin_field};

/// `GET /.well-known/radis/status`
pub const STATUS_PATH: &str = "/.well-known/radis/status";
/// `POST /.well-known/radis/invalidate` (delivery profile §5.1).
pub const INVALIDATE_PATH: &str = "/.well-known/radis/invalidate";

/// Which edge-owned endpoint a path names, if any.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WellKnown {
    /// The counters endpoint.
    Status,
    /// The out-of-band invalidation endpoint.
    Invalidate,
}

/// Classify a request path. Query strings are ignored.
#[must_use]
pub fn route(path: &str) -> Option<WellKnown> {
    match path {
        STATUS_PATH => Some(WellKnown::Status),
        INVALIDATE_PATH => Some(WellKnown::Invalidate),
        _ => None,
    }
}

/// What the edge should answer for an out-of-band invalidation request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Invalidate {
    /// Authenticated, well-formed, and authorized: invalidate these groups
    /// in this normalized origin, answer 204.
    Accepted(String, Vec<Group>),
    /// 404: no `--auth-token` is configured, so the endpoint is not exposed
    /// at all (delivery profile §5.4).
    NotExposed,
    /// 405, with `Allow: POST`.
    MethodNotAllowed,
    /// 401, with this `WWW-Authenticate` challenge.
    Unauthorized(&'static str),
    /// 400, for this reason.
    BadRequest(&'static str),
    /// 403: the request is authenticated and well-formed, but names an
    /// origin the authenticated principal is not authorized to invalidate
    /// for (delivery profile §5.2.2). Nothing is applied.
    Forbidden,
}

/// Decide the response to an out-of-band invalidation request.
///
/// `configured_token` is `--auth-token`; `allowed_origins` is
/// `--invalidate-origin`, already validated and normalized at startup;
/// `method` is the request method; `authorization`, `groups_header` and
/// `origin_header` are the raw `Authorization`, `Cache-Group-Invalidation`
/// and `RADIS-Invalidation-Origin` request header values.
///
/// Order matters and is part of the contract (delivery profile §5.3,
/// §5.2.2): authenticate, then parse `Cache-Group-Invalidation`, then parse
/// `RADIS-Invalidation-Origin`, then authorize the named origin, then apply.
/// Authentication comes first so an unauthenticated caller learns nothing
/// about whether either field would have been accepted (§7.4). Authorizing
/// the named origin necessarily comes after parsing it — there is nothing
/// to authorize before then — so it is checked last, immediately before
/// acceptance.
#[must_use]
pub fn decide_invalidate(
    configured_token: Option<&str>,
    allowed_origins: &[String],
    method: &str,
    authorization: Option<&str>,
    groups_header: Option<&str>,
    origin_header: Option<&str>,
) -> Invalidate {
    // §5.4: "an endpoint that cannot yet enforce authentication MUST NOT be
    // exposed at all". Answered before the method check so that an
    // unconfigured edge looks uniformly like it has no such endpoint.
    let Some(token) = configured_token else {
        return Invalidate::NotExposed;
    };
    if !method.eq_ignore_ascii_case("POST") {
        return Invalidate::MethodNotAllowed;
    }

    match authorization {
        None => return Invalidate::Unauthorized("Bearer"),
        Some(value) => {
            let Some(presented) = value.strip_prefix("Bearer ").or_else(|| {
                // Tolerate the case-insensitive scheme name RFC 9110 requires.
                let (scheme, rest) = value.split_once(' ')?;
                scheme.eq_ignore_ascii_case("bearer").then_some(rest)
            }) else {
                return Invalidate::Unauthorized(
                    "Bearer error=\"invalid_request\", error_description=\"expected a Bearer credential\"",
                );
            };
            if !constant_time_eq(presented.trim().as_bytes(), token.as_bytes()) {
                // RFC 6750 §3.1: an invalid token is a 401, not a 403.
                return Invalidate::Unauthorized("Bearer error=\"invalid_token\"");
            }
        }
    }

    // §5.2: intent is carried by the header, never by the body.
    let Some(raw) = groups_header else {
        return Invalidate::BadRequest("missing Cache-Group-Invalidation header");
    };
    let groups = match parse_cache_group_invalidation(raw) {
        // §5.3: a malformed value is a 400. Note that the profile's parsing
        // rules reject in full — no partial recovery — so this is all or
        // nothing (§3.3.1 rule 1).
        Err(_) => return Invalidate::BadRequest("malformed Cache-Group-Invalidation header"),
        Ok(groups) => groups,
    };

    // §5.2.1: the event names its own scope. A missing or malformed value
    // is a 400 with no fallback to the request's own origin — guessing one
    // is exactly how the failure this field exists to fix becomes silent
    // again (§5.3).
    let Some(raw_origin) = origin_header else {
        return Invalidate::BadRequest("missing RADIS-Invalidation-Origin header");
    };
    let Some(origin) = parse_invalidation_origin(raw_origin) else {
        return Invalidate::BadRequest("malformed RADIS-Invalidation-Origin header");
    };

    // §5.2.2: authorization is per named origin, checked after the origin
    // is known and never assumed from how the caller connected.
    if !allowed_origins.iter().any(|allowed| allowed == &origin) {
        return Invalidate::Forbidden;
    }

    Invalidate::Accepted(origin, groups)
}

/// Parse the `RADIS-Invalidation-Origin` field value into a normalized URI
/// origin (delivery profile §5.2.1).
///
/// The shared RFC 9651 String Item parser ignores well-formed unknown
/// parameters, rejects malformed parameters and List-shaped input, then
/// validates and normalizes the URI origin.
fn parse_invalidation_origin(raw: &str) -> Option<String> {
    parse_invalidation_origin_field(raw)
        .ok()
        .map(|origin| origin.to_string())
}

/// Compare two byte strings without leaking the position of the first
/// difference through timing.
///
/// The length is not secret (an attacker can vary its own token freely), so
/// the early length check is deliberate.
#[must_use]
pub fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

#[cfg(test)]
mod tests {
    use super::*;

    const TOKEN: &str = "s3cret-token";
    const SHOP: &str = "\"https://shop.example\"";

    fn allowlist() -> Vec<String> {
        vec!["https://shop.example".to_string()]
    }

    fn decide(auth: Option<&str>, groups: Option<&str>) -> Invalidate {
        decide_invalidate(Some(TOKEN), &allowlist(), "POST", auth, groups, Some(SHOP))
    }

    #[test]
    fn routes_only_the_two_exact_paths() {
        assert_eq!(route(STATUS_PATH), Some(WellKnown::Status));
        assert_eq!(route(INVALIDATE_PATH), Some(WellKnown::Invalidate));
        assert_eq!(route("/.well-known/radis/"), None);
        assert_eq!(route("/article/1"), None);
        assert_eq!(route("/.well-known/radis/invalidate/x"), None);
    }

    #[test]
    fn correct_token_and_well_formed_header_is_accepted() {
        let out = decide(
            Some("Bearer s3cret-token"),
            Some("\"article:1\", \"articles:index\""),
        );
        match out {
            Invalidate::Accepted(origin, groups) => {
                assert_eq!(origin, "https://shop.example");
                let names: Vec<_> = groups.iter().map(Group::as_str).collect();
                assert_eq!(names, ["article:1", "articles:index"]);
            }
            other => panic!("expected acceptance, got {other:?}"),
        }
    }

    #[test]
    fn the_scheme_name_is_case_insensitive() {
        assert!(matches!(
            decide(Some("bearer s3cret-token"), Some("\"g\"")),
            Invalidate::Accepted(_, _)
        ));
    }

    #[test]
    fn a_wrong_token_is_unauthorized_with_an_invalid_token_challenge() {
        assert_eq!(
            decide(Some("Bearer wrong"), Some("\"g\"")),
            Invalidate::Unauthorized("Bearer error=\"invalid_token\"")
        );
    }

    #[test]
    fn a_missing_credential_is_unauthorized() {
        assert_eq!(
            decide(None, Some("\"g\"")),
            Invalidate::Unauthorized("Bearer")
        );
    }

    #[test]
    fn a_non_bearer_credential_is_unauthorized() {
        assert!(matches!(
            decide(Some("Basic aGk6dGhlcmU="), Some("\"g\"")),
            Invalidate::Unauthorized(_)
        ));
        assert!(matches!(
            decide(Some("nonsense"), Some("\"g\"")),
            Invalidate::Unauthorized(_)
        ));
    }

    #[test]
    fn authentication_is_checked_before_the_payload_is_parsed() {
        // A malformed header with a bad token must still read as 401, not
        // 400: an unauthenticated caller learns nothing about parsing.
        assert!(matches!(
            decide(Some("Bearer wrong"), Some("not-an-sf-list")),
            Invalidate::Unauthorized(_)
        ));
        assert!(matches!(decide(None, None), Invalidate::Unauthorized(_)));
    }

    #[test]
    fn authentication_is_also_checked_before_the_origin_field_is_parsed() {
        // An unauthenticated caller must learn nothing about the origin
        // field's validity either — not just the group field's (§7.4).
        assert!(matches!(
            decide_invalidate(
                Some(TOKEN),
                &allowlist(),
                "POST",
                Some("Bearer wrong"),
                Some("\"g\""),
                Some("not-an-sf-string"),
            ),
            Invalidate::Unauthorized(_)
        ));
        assert!(matches!(
            decide_invalidate(
                Some(TOKEN),
                &allowlist(),
                "POST",
                Some("Bearer wrong"),
                Some("\"g\""),
                None,
            ),
            Invalidate::Unauthorized(_)
        ));
    }

    #[test]
    fn a_missing_or_malformed_group_header_is_a_bad_request() {
        assert!(matches!(
            decide(Some("Bearer s3cret-token"), None),
            Invalidate::BadRequest(_)
        ));
        for malformed in ["", "bare-token", "\"a\",", "\"unterminated", "42"] {
            assert!(
                matches!(
                    decide(Some("Bearer s3cret-token"), Some(malformed)),
                    Invalidate::BadRequest(_)
                ),
                "{malformed:?} must be rejected"
            );
        }
    }

    #[test]
    fn a_missing_origin_header_is_a_bad_request_with_no_fallback() {
        // §5.3: absent, not a default to the request's own origin.
        assert_eq!(
            decide_invalidate(
                Some(TOKEN),
                &allowlist(),
                "POST",
                Some("Bearer s3cret-token"),
                Some("\"g\""),
                None,
            ),
            Invalidate::BadRequest("missing RADIS-Invalidation-Origin header")
        );
    }

    #[test]
    fn a_malformed_origin_header_is_a_bad_request() {
        for malformed in [
            "",
            "shop.example",     // no scheme: not a valid sf-string content either way
            "\"shop.example\"", // valid sf-string, but not a URI origin (no scheme)
            "\"https://shop.example/x\"", // a path is not part of an origin
            "\"https://a\", \"https://b\"", // two members, not one sf-string
            "not-quoted",
        ] {
            assert_eq!(
                decide_invalidate(
                    Some(TOKEN),
                    &allowlist(),
                    "POST",
                    Some("Bearer s3cret-token"),
                    Some("\"g\""),
                    Some(malformed),
                ),
                Invalidate::BadRequest("malformed RADIS-Invalidation-Origin header"),
                "{malformed:?} must be rejected"
            );
        }
    }

    #[test]
    fn an_origin_outside_the_allowlist_is_forbidden() {
        assert_eq!(
            decide_invalidate(
                Some(TOKEN),
                &["https://other.example".to_string()],
                "POST",
                Some("Bearer s3cret-token"),
                Some("\"g\""),
                Some(SHOP),
            ),
            Invalidate::Forbidden
        );
    }

    #[test]
    fn an_empty_allowlist_forbids_every_origin() {
        assert_eq!(
            decide_invalidate(
                Some(TOKEN),
                &[],
                "POST",
                Some("Bearer s3cret-token"),
                Some("\"g\""),
                Some(SHOP),
            ),
            Invalidate::Forbidden
        );
    }

    #[test]
    fn the_named_origin_is_normalized_before_being_checked_against_the_allowlist() {
        // "https://Shop.Example:443" and "https://shop.example" name the
        // same origin (§5.2.1) — the allowlist holds the normalized form,
        // and an unnormalized but equivalent spelling on the wire must
        // still match it.
        let out = decide_invalidate(
            Some(TOKEN),
            &allowlist(),
            "POST",
            Some("Bearer s3cret-token"),
            Some("\"g\""),
            Some("\"https://Shop.Example:443\""),
        );
        assert_eq!(
            out,
            Invalidate::Accepted(
                "https://shop.example".to_string(),
                vec![Group::new("g").unwrap()]
            )
        );
    }

    #[test]
    fn without_a_configured_token_the_endpoint_does_not_exist() {
        assert_eq!(
            decide_invalidate(
                None,
                &allowlist(),
                "POST",
                Some("Bearer anything"),
                Some("\"g\""),
                Some(SHOP),
            ),
            Invalidate::NotExposed
        );
        assert_eq!(
            decide_invalidate(None, &allowlist(), "GET", None, None, None),
            Invalidate::NotExposed
        );
    }

    #[test]
    fn other_methods_are_not_allowed() {
        assert_eq!(
            decide_invalidate(
                Some(TOKEN),
                &allowlist(),
                "GET",
                Some("Bearer s3cret-token"),
                Some("\"g\""),
                Some(SHOP),
            ),
            Invalidate::MethodNotAllowed
        );
        assert_eq!(
            decide_invalidate(Some(TOKEN), &allowlist(), "DELETE", None, None, None),
            Invalidate::MethodNotAllowed
        );
    }

    #[test]
    fn the_compliance_floor_of_thirty_two_groups_is_accepted() {
        // delivery profile §3.3.4.
        let names: Vec<String> = (0..32).map(|i| format!("app:entity:{i:021}")).collect();
        assert!(names.iter().all(|n| n.len() == 32));
        let header = names
            .iter()
            .map(|n| format!("\"{n}\""))
            .collect::<Vec<_>>()
            .join(", ");
        match decide(Some("Bearer s3cret-token"), Some(&header)) {
            Invalidate::Accepted(_, groups) => assert_eq!(groups.len(), 32),
            other => panic!("floor case rejected: {other:?}"),
        }
    }

    #[test]
    fn constant_time_eq_is_still_an_equality_test() {
        assert!(constant_time_eq(b"abc", b"abc"));
        assert!(!constant_time_eq(b"abc", b"abd"));
        assert!(!constant_time_eq(b"abc", b"ab"));
        assert!(constant_time_eq(b"", b""));
    }
}
