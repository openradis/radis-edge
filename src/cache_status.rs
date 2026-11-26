//! `Cache-Status` (RFC 9211): what this cache actually did, said out loud.
//!
//! The field is a Structured Fields List whose members are the caches that
//! handled the response, ordered origin-first. `radis-edge` is the cache
//! closest to the user agent, so it *appends* its member; an upstream
//! cache's own member (if any) is left untouched in front of ours.
//!
//! Every value this module produces is truthful by construction:
//! [`CacheStatus`] has no field that is not set from an observed fact at
//! the point the response header is written. In particular `stored` is only
//! ever set after admission has completed. Streamed GET response headers
//! omit it even when the body is ultimately stored.

use std::borrow::Cow;
use std::fmt;

/// The `cache-name` this edge identifies itself by. A bare `sf-token`, so
/// it needs no quoting.
pub const CACHE_NAME: &str = "radis-edge";

/// Why the request was forwarded upstream (RFC 9211 §2.1).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fwd {
    /// The method or request made the response uncacheable up front.
    Bypass,
    /// No stored response matched the key.
    Miss,
    /// A stored response matched the key, but no stored *variant* matched
    /// the request's selecting header fields (RFC 9211 §2.1). The cache
    /// holds this resource; it does not hold this representation.
    VaryMiss,
    /// A stored response matched but could not be used as-is.
    Stale,
    /// The request itself demanded a forward (`Cache-Control: no-cache`).
    Request,
    /// The method is one this cache does not serve from store.
    Method,
}

impl Fwd {
    fn as_str(self) -> &'static str {
        match self {
            Fwd::Bypass => "bypass",
            Fwd::Miss => "miss",
            Fwd::VaryMiss => "vary-miss",
            Fwd::Stale => "stale",
            Fwd::Request => "request",
            Fwd::Method => "method",
        }
    }
}

/// One `Cache-Status` list member for this cache.
#[derive(Debug, Clone, Default)]
pub struct CacheStatus {
    /// The response was obtained from store.
    pub hit: bool,
    /// The request was forwarded upstream, for this reason.
    pub fwd: Option<Fwd>,
    /// Status code the upstream returned for the forwarded request.
    pub fwd_status: Option<u16>,
    /// The upstream response was stored before this header was written.
    pub stored: bool,
    /// This request was collapsed onto another request's forward.
    pub collapsed: bool,
    /// Remaining freshness lifetime in seconds; negative when stale.
    pub ttl: Option<i64>,
    /// Implementation-specific explanation.
    pub detail: Option<Cow<'static, str>>,
}

impl CacheStatus {
    /// A fresh hit with `ttl` seconds of freshness left.
    #[must_use]
    pub fn hit(ttl: i64) -> Self {
        CacheStatus {
            hit: true,
            ttl: Some(ttl),
            ..Default::default()
        }
    }

    /// A hit served past expiry, explained by `detail` (for example
    /// `"stale-while-revalidate"`).
    #[must_use]
    pub fn stale_hit(ttl: i64, detail: &'static str) -> Self {
        CacheStatus {
            hit: true,
            ttl: Some(ttl),
            detail: Some(Cow::Borrowed(detail)),
            ..Default::default()
        }
    }

    /// A forward upstream.
    #[must_use]
    pub fn forwarded(fwd: Fwd) -> Self {
        CacheStatus {
            fwd: Some(fwd),
            ..Default::default()
        }
    }

    /// Set `detail`.
    #[must_use]
    pub fn with_detail(mut self, detail: impl Into<Cow<'static, str>>) -> Self {
        self.detail = Some(detail.into());
        self
    }

    /// Mark this member as collapsed onto another request's forward.
    #[must_use]
    pub fn collapsed(mut self) -> Self {
        self.collapsed = true;
        self
    }
}

impl fmt::Display for CacheStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(CACHE_NAME)?;
        if self.hit {
            f.write_str("; hit")?;
        }
        if let Some(fwd) = self.fwd {
            write!(f, "; fwd={}", fwd.as_str())?;
        }
        if let Some(code) = self.fwd_status {
            write!(f, "; fwd-status={code}")?;
        }
        if self.collapsed {
            f.write_str("; collapsed")?;
        }
        if self.stored {
            f.write_str("; stored")?;
        }
        if let Some(ttl) = self
            .ttl
            .filter(|v| (-999_999_999_999_999..=999_999_999_999_999).contains(v))
        {
            write!(f, "; ttl={ttl}")?;
        }
        if let Some(detail) = &self.detail {
            write!(f, "; detail={}", sf_string(detail))?;
        }
        Ok(())
    }
}

/// Serialize `s` as an RFC 9651 `sf-string`.
///
/// Only `"` and `\` are escaped; anything outside printable ASCII cannot be
/// represented and is dropped, which is safe because every `detail` this
/// crate produces is a fixed ASCII token.
fn sf_string(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('"');
    for c in s.chars() {
        match c {
            '"' | '\\' => {
                out.push('\\');
                out.push(c);
            }
            c if c.is_ascii() && !c.is_ascii_control() => out.push(c),
            _ => {}
        }
    }
    out.push('"');
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unrepresentable_ttl_is_omitted_instead_of_breaking_structured_fields() {
        for ttl in [
            i64::MIN,
            -1_000_000_000_000_000,
            1_000_000_000_000_000,
            i64::MAX,
        ] {
            let wire = CacheStatus::hit(ttl).to_string();
            assert!(!wire.contains("ttl="));
            sfv::Parser::parse_list(wire.as_bytes()).unwrap();
        }
        for ttl in [-999_999_999_999_999, 0, 999_999_999_999_999] {
            let wire = CacheStatus::hit(ttl).to_string();
            assert!(wire.contains(&format!("ttl={ttl}")));
            sfv::Parser::parse_list(wire.as_bytes()).unwrap();
        }
    }

    #[test]
    fn fresh_hit() {
        assert_eq!(CacheStatus::hit(42).to_string(), "radis-edge; hit; ttl=42");
    }

    #[test]
    fn stale_hit_reports_a_negative_ttl_and_the_window_that_allowed_it() {
        assert_eq!(
            CacheStatus::stale_hit(-12, "stale-while-revalidate").to_string(),
            "radis-edge; hit; ttl=-12; detail=\"stale-while-revalidate\""
        );
    }

    #[test]
    fn forwarded_miss_that_was_stored() {
        let mut s = CacheStatus::forwarded(Fwd::Miss);
        s.fwd_status = Some(200);
        s.stored = true;
        assert_eq!(
            s.to_string(),
            "radis-edge; fwd=miss; fwd-status=200; stored"
        );
    }

    #[test]
    fn forwarded_miss_that_was_not_stored_says_why() {
        let mut s = CacheStatus::forwarded(Fwd::Miss).with_detail("no-store");
        s.fwd_status = Some(200);
        assert_eq!(
            s.to_string(),
            "radis-edge; fwd=miss; fwd-status=200; detail=\"no-store\""
        );
    }

    #[test]
    fn collapsed_request() {
        assert_eq!(
            CacheStatus::forwarded(Fwd::Miss).collapsed().to_string(),
            "radis-edge; fwd=miss; collapsed"
        );
    }

    #[test]
    fn a_vary_miss_uses_rfc_9211s_own_token() {
        let mut s = CacheStatus::forwarded(Fwd::VaryMiss);
        s.fwd_status = Some(200);
        s.stored = true;
        assert_eq!(
            s.to_string(),
            "radis-edge; fwd=vary-miss; fwd-status=200; stored"
        );
    }

    #[test]
    fn bare_name_when_nothing_is_known() {
        assert_eq!(CacheStatus::default().to_string(), "radis-edge");
    }

    #[test]
    fn detail_is_escaped_as_an_sf_string() {
        assert_eq!(sf_string("a\"b\\c"), "\"a\\\"b\\\\c\"");
        assert_eq!(sf_string("plain"), "\"plain\"");
        assert_eq!(sf_string("drop\u{1}me\u{e9}"), "\"dropme\"");
    }

    #[test]
    fn every_rendered_value_is_a_valid_header_value() {
        let cases = [
            CacheStatus::hit(0),
            CacheStatus::stale_hit(-1, "stale-if-error"),
            CacheStatus::forwarded(Fwd::Bypass).with_detail("private"),
            CacheStatus::forwarded(Fwd::Stale).collapsed(),
            CacheStatus::forwarded(Fwd::Request),
            CacheStatus::forwarded(Fwd::Method),
            CacheStatus::forwarded(Fwd::VaryMiss),
        ];
        for c in cases {
            let rendered = c.to_string();
            http::HeaderValue::from_str(&rendered)
                .unwrap_or_else(|e| panic!("{rendered:?} is not a header value: {e}"));
        }
    }

    #[test]
    fn every_rendered_value_parses_as_an_rfc_9211_structured_field_list() {
        let cases = [
            CacheStatus::default(),
            CacheStatus::hit(0),
            CacheStatus::stale_hit(-1, "stale-if-error"),
            CacheStatus::forwarded(Fwd::Bypass).with_detail("private"),
            CacheStatus::forwarded(Fwd::Stale).collapsed(),
            CacheStatus::forwarded(Fwd::Request),
            CacheStatus::forwarded(Fwd::Method),
            CacheStatus::forwarded(Fwd::VaryMiss),
        ];
        for case in cases {
            let rendered = case.to_string();
            sfv::Parser::parse_list(rendered.as_bytes())
                .unwrap_or_else(|error| panic!("{rendered:?} is not an RFC 9651 List: {error}"));
        }
    }
}
