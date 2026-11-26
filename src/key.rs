//! Cache keys.
//!
//! A key is method, URI origin, and the full path-with-query, joined by a
//! byte (`\x1f`) that cannot appear in any of them. Method is part of the
//! key so a stored `HEAD` (which has no body) can never be served to a
//! `GET`.
//!
//! The URI origin is the normalized scheme and authority of the inbound
//! request. It is included even though v0 forwards everything to a single
//! `--origin`: two authorities are two resources and two group namespaces,
//! even when one backend server answers for both. This is the structural
//! boundary required by delivery profile §7.2. The cache's group index and
//! invalidation fences recover this component with [`origin_from_cache_key`]
//! so a group string chosen under one origin can never reach another.
//!
//! On the plain-HTTP listener an origin-form request has no scheme in its
//! request target, so the process's validated `--external-scheme` supplies
//! the public scheme. Absolute-form targets must agree with that setting.
//! Default ports are normalized away, and scheme and host case are
//! normalized, so spelling aliases do not accidentally split one origin's
//! invalidation namespace.

const SEP: char = '\u{1f}';

/// Normalize trusted scheme/authority input for convenience and test keys.
///
/// This helper is not an admission validator: malformed input is preserved
/// in a synthetic namespace. Never use it to admit an untrusted request.
/// Production request admission validates with [`radis_http::UriOrigin`]
/// and also checks Host/target agreement before constructing cache keys.
#[must_use]
pub fn request_origin(scheme: &str, authority: &str) -> String {
    radis_http::UriOrigin::from_scheme_authority(scheme, authority).map_or_else(
        |_| format!("{}://{authority}", scheme.to_ascii_lowercase()),
        |origin| origin.to_string(),
    )
}

/// Parse a full URI origin string — `scheme "://" host [ ":" port ]`, and
/// nothing else — into this cache's canonical origin form.
///
/// Used to validate and normalize the `RADIS-Invalidation-Origin` field
/// (delivery profile §5.2.1). Paths other than bare `/`, query, fragment,
/// userinfo and invalid ports are rejected rather than discarded. The same
/// [`radis_http::UriOrigin`] parser governs production request admission.
#[must_use]
pub fn parse_uri_origin(raw: &str) -> Option<String> {
    radis_http::UriOrigin::parse(raw)
        .ok()
        .map(|origin| origin.to_string())
}

/// Build a cache key from an already-normalized URI origin.
#[must_use]
pub fn cache_key_for_origin(method: &str, origin: &str, path_and_query: &str) -> String {
    let mut key = String::with_capacity(method.len() + origin.len() + path_and_query.len() + 2);
    key.push_str(method);
    key.push(SEP);
    key.push_str(origin);
    key.push(SEP);
    key.push_str(path_and_query);
    key
}

/// Build the cache key for a request.
///
/// Convenience form for an origin-form request on the plain-HTTP listener.
/// `authority` is trusted input, normalized via [`request_origin`]; this
/// helper does not validate untrusted request admission.
#[must_use]
pub fn cache_key(method: &str, authority: &str, path_and_query: &str) -> String {
    cache_key_for_origin(method, &request_origin("http", authority), path_and_query)
}

/// Return the normalized URI-origin component embedded in a cache key.
///
/// Cache unit tests also use short synthetic keys. Those deliberately share
/// an empty test namespace rather than making malformed input observable to
/// production, where all keys are constructed by this module.
#[must_use]
pub fn origin_from_cache_key(key: &str) -> &str {
    let mut parts = key.splitn(3, SEP);
    let _method = parts.next();
    let Some(origin) = parts.next() else {
        return "";
    };
    if parts.next().is_some() { origin } else { "" }
}

/// The `GET` key corresponding to a request for `path_and_query`.
///
/// Used to apply RFC 9111 §4.4 (an unsafe method invalidates the stored
/// responses for its own target URI) to both stored methods.
#[must_use]
pub fn sibling_keys(origin: &str, path_and_query: &str) -> [String; 2] {
    [
        cache_key_for_origin("GET", origin, path_and_query),
        cache_key_for_origin("HEAD", origin, path_and_query),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn method_host_and_query_all_participate() {
        let base = cache_key("GET", "example.com", "/a?x=1");
        assert_ne!(base, cache_key("HEAD", "example.com", "/a?x=1"));
        assert_ne!(base, cache_key("GET", "other.com", "/a?x=1"));
        assert_ne!(base, cache_key("GET", "example.com", "/a?x=2"));
        assert_ne!(base, cache_key("GET", "example.com", "/a"));
    }

    #[test]
    fn scheme_and_port_participate_in_the_uri_origin() {
        let http = request_origin("http", "example.com");
        let https = request_origin("https", "example.com");
        let alternate = request_origin("http", "example.com:8080");
        assert_ne!(http, https);
        assert_ne!(http, alternate);
    }

    #[test]
    fn origin_aliases_are_canonicalized() {
        assert_eq!(
            request_origin("HTTP", "Example.COM:80"),
            request_origin("http", "example.com")
        );
        assert_eq!(
            request_origin("HTTPS", "Example.COM:443"),
            request_origin("https", "example.com")
        );
    }

    #[test]
    fn host_is_case_insensitive() {
        assert_eq!(
            cache_key("GET", "Example.COM", "/a"),
            cache_key("GET", "example.com", "/a")
        );
    }

    #[test]
    fn malformed_or_missing_authorities_are_not_uri_origins() {
        for authority in ["", "a/b", "user@example.com", "[::1"] {
            assert!(
                radis_http::UriOrigin::from_scheme_authority("http", authority).is_err(),
                "{authority:?}"
            );
        }
    }

    #[test]
    fn components_cannot_be_smuggled_across_the_separator() {
        // A path may contain anything URL-legal, but not the separator, so
        // no path can forge a different host.
        assert_ne!(cache_key("GET", "a", "/b"), cache_key("GET", "a/b", ""));
    }

    #[test]
    fn sibling_keys_cover_both_stored_methods() {
        let origin = request_origin("http", "example.com");
        let [get, head] = sibling_keys(&origin, "/a");
        assert_eq!(get, cache_key("GET", "example.com", "/a"));
        assert_eq!(head, cache_key("HEAD", "example.com", "/a"));
    }

    #[test]
    fn parse_uri_origin_accepts_a_bare_scheme_and_authority() {
        assert_eq!(
            parse_uri_origin("https://shop.example").as_deref(),
            Some("https://shop.example")
        );
        assert_eq!(
            parse_uri_origin("https://shop.example/").as_deref(),
            Some("https://shop.example"),
            "a bare trailing slash is still an empty path"
        );
    }

    #[test]
    fn parse_uri_origin_normalizes_exactly_like_request_origin() {
        assert_eq!(
            parse_uri_origin("https://Shop.Example:443").as_deref(),
            Some("https://shop.example"),
            "default port stripped, case folded"
        );
        assert_eq!(
            parse_uri_origin("HTTP://Shop.Example:80").as_deref(),
            Some("http://shop.example")
        );
        assert_eq!(
            parse_uri_origin("https://shop.example:8443").as_deref(),
            Some("https://shop.example:8443"),
            "a non-default port is kept"
        );
    }

    #[test]
    fn parse_uri_origin_rejects_anything_beyond_scheme_and_authority() {
        for bad in [
            "shop.example",                 // no scheme
            "https://",                     // no authority
            "https://shop.example/path",    // a path
            "https://shop.example?x=1",     // a query
            "https://user@shop.example",    // userinfo
            "https://user:pw@shop.example", // userinfo with password
            "not a url at all",
            "",
            "mailto:nobody@shop.example",
        ] {
            assert!(
                parse_uri_origin(bad).is_none(),
                "{bad:?} must not parse as a URI origin"
            );
        }
    }

    #[test]
    fn the_origin_can_be_recovered_without_parsing_the_request_path() {
        let origin = request_origin("http", "example.com:8080");
        let key = cache_key_for_origin("GET", &origin, "/a?next=http://other.example/");
        assert_eq!(origin_from_cache_key(&key), origin);
        assert_eq!(origin_from_cache_key("synthetic-test-key"), "");
    }
}
