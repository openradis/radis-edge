//! `Vary` (RFC 9110 §12.5.5, RFC 9111 §4.1): the *secondary* cache key.
//!
//! The primary key ([`key`](crate::key)) is method + host + path-and-query.
//! It identifies a **resource**. `Vary` says that one resource has more than
//! one *representation*, and names the request header fields that decide
//! which one a given request gets. Those field names, normalized, are a
//! [`VarySpec`]; the request's recorded values for them are a [`Selector`].
//!
//! # The cache does not understand what it is selecting on
//!
//! This module contains no `Accept-*` allowlist and no content-negotiation
//! logic, on purpose. RFC 9110 §12.5.5 says a cache selects a stored
//! response whose nominated field values match those of the presented
//! request, and it says nothing about the *semantics* of those fields. So
//! this cache records and compares, and nothing more:
//!
//! - **absent is not the same as present-but-empty.** `Option<Vec<…>>`, not
//!   `Vec<…>`: a request with no `Accept-Language` and a request with
//!   `Accept-Language:` (empty) select different representations, because
//!   an origin is entitled to treat them differently.
//! - **repeated field lines are preserved, in order.** Two
//!   `X-Thing: a` / `X-Thing: b` lines are not silently folded into one
//!   value, and the reverse order is a different selector.
//! - **comparison is on bytes**, after one consistent OWS trim. No q-value
//!   parsing, no case folding of values, no reordering. `gzip, br` and
//!   `br, gzip` are different selectors even though an origin would very
//!   likely answer both identically.
//!
//! That trade is deliberate and one-directional: a conservative *false
//! miss* costs an origin request, and a *false hit* serves one client the
//! representation negotiated for another. Only the second one is a bug.
//!
//! # The sensitive-selector denylist
//!
//! A **denylist**, not an allowlist: arbitrary fields (`Origin`,
//! `User-Agent`, `Sec-CH-UA`, `X-Site-Version`, anything an application
//! invents) are perfectly good selectors and are supported. A small set is
//! refused, and refusing means **the response is not stored at all** — the
//! field is never quietly dropped from the schema, because a schema that
//! omits a field the origin varies on is exactly how one user gets another
//! user's representation.
//!
//! | Field | Why |
//! | --- | --- |
//! | `Cookie` | Privacy and cardinality. A cookie jar is per-user; keying on it turns a shared cache into a per-user store that never hits, and one mistake in the comparison leaks a session's representation. |
//! | `Authorization` | Security. RFC 9111 §3.5 already restricts what a shared cache may store for an authorized request; making the credential part of the cache key would invite storing per-credential representations. |
//! | `Proxy-Authorization` | Same, and it is hop-by-hop besides. |
//! | hop-by-hop fields | They describe *this connection*, not the representation (RFC 9110 §7.6.1). A selector built from them is meaningless across hops and unstable within one. |

use http::header::VARY;
use http::{HeaderMap, HeaderName, HeaderValue};

/// Request header fields this cache refuses to use as a selector, beyond
/// the hop-by-hop set. See the module docs for the reasoning.
pub const DENIED_SELECTORS: &[&str] = &["authorization", "cookie", "proxy-authorization"];

/// Is `name` (lowercase) a field this cache will not select on?
#[must_use]
pub fn is_denied_selector(name: &str) -> bool {
    DENIED_SELECTORS.contains(&name) || crate::headers::is_hop_by_hop(name)
}

/// The normalized set of request header fields a response varies on.
///
/// Normalization is total: names are lowercased, deduplicated, and sorted,
/// so `Vary: Accept, Accept-Language` and `Vary: Accept-Language, Accept`
/// are the *same* schema and one does not supersede the other.
///
/// [`VarySpec::None`] is a real schema, not a missing one: a resource that
/// declares no `Vary` has exactly one representation, and a later response
/// that declares `Vary: Accept-Language` is a genuine schema transition
/// away from it — handled by the same code path as any other transition,
/// never special-cased.
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
pub enum VarySpec {
    /// No `Vary`: one representation per primary key.
    #[default]
    None,
    /// Selection is on these field names (lowercase, sorted, deduplicated).
    Fields(Vec<Box<str>>),
}

impl VarySpec {
    /// The nominated field names, in normalized order. Empty for
    /// [`VarySpec::None`].
    #[must_use]
    pub fn fields(&self) -> &[Box<str>] {
        match self {
            VarySpec::None => &[],
            VarySpec::Fields(f) => f,
        }
    }
}

/// Why a `Vary` field cannot be turned into a schema this cache may store
/// under.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VaryProblem {
    /// `Vary: *` — RFC 9110 §12.5.5: the response is not reusable for any
    /// other request, so there is nothing to store.
    Asterisk,
    /// A nominated field is on the sensitive denylist.
    Denied,
    /// A nominated field name is not a valid HTTP field name.
    Malformed,
}

impl VaryProblem {
    /// The `Cache-Status` `detail` token this problem reports.
    #[must_use]
    pub fn detail(self) -> &'static str {
        match self {
            VaryProblem::Asterisk => "vary-asterisk",
            VaryProblem::Denied => "vary-denied",
            VaryProblem::Malformed => "vary-malformed",
        }
    }
}

/// Read `Vary` off a response and normalize it into a schema.
///
/// Every field line is combined first (RFC 9110 §5.3), so a response
/// carrying two `Vary` lines is read exactly as one comma-joined field
/// would be. Empty list elements are ignored, per RFC 9110 §5.6.1's
/// recipient rule; anything else that is not a valid field name is an
/// error, not something to skip.
///
/// # Errors
///
/// [`VaryProblem`], when the field names a wildcard, a denied selector, or
/// something that is not a field name at all. The caller's obligation in
/// every one of those cases is the same: serve the response, store nothing,
/// and say why.
pub fn evaluate(headers: &HeaderMap) -> Result<VarySpec, VaryProblem> {
    let mut names: Vec<Box<str>> = Vec::new();
    for value in headers.get_all(VARY) {
        let Ok(text) = value.to_str() else {
            return Err(VaryProblem::Malformed);
        };
        for raw in text.split(',') {
            let candidate = raw.trim_matches(|c: char| c == ' ' || c == '\t');
            if candidate.is_empty() {
                continue;
            }
            if candidate == "*" {
                return Err(VaryProblem::Asterisk);
            }
            let Ok(name) = HeaderName::from_bytes(candidate.as_bytes()) else {
                return Err(VaryProblem::Malformed);
            };
            if is_denied_selector(name.as_str()) {
                return Err(VaryProblem::Denied);
            }
            names.push(Box::from(name.as_str()));
        }
    }
    if names.is_empty() {
        return Ok(VarySpec::None);
    }
    names.sort_unstable();
    names.dedup();
    Ok(VarySpec::Fields(names))
}

/// How many times a stored variant's selector is owned.
///
/// Two, and this is the load-bearing part: the variant holds one, and the
/// LRU ordering index holds a full clone as part of its `(key, selector)`
/// value. A clone of a `Selector` clones every `Box<[u8]>` in it, so the
/// *value bytes* are genuinely allocated twice — unlike the key, which is
/// an `Arc<str>` and is shared.
const SELECTOR_COPIES: usize = 2;

/// Bytes charged per nominated field in [`Selector::accounted_bytes`]: the
/// `Option<Vec<…>>` slot and each `Vec`'s own allocation header, in both
/// copies.
const SELECTOR_FIELD_OVERHEAD: usize = 32;

/// Bytes charged per recorded field value, on top of [`SELECTOR_COPIES`]
/// times its text: a `Box<[u8]>` fat pointer in both copies, plus allocator
/// bookkeeping and rounding.
const SELECTOR_VALUE_OVERHEAD: usize = 32;

/// One request's recorded values for the fields a [`VarySpec`] nominates.
///
/// Positionally aligned with [`VarySpec::fields`]: entry *i* is the value
/// list for field *i*, and `None` means the request did not carry that
/// field at all. Two selectors are equal exactly when every nominated
/// field matches — which is what makes an absent field match only a
/// recorded-absent one.
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
pub struct Selector {
    values: Vec<Option<Vec<Box<[u8]>>>>,
}

impl Selector {
    /// Record what `request` presents for every field `vary` nominates.
    #[must_use]
    pub fn for_request(vary: &VarySpec, request: &HeaderMap) -> Selector {
        let values = vary
            .fields()
            .iter()
            .map(|name| {
                if !request.contains_key(name.as_ref()) {
                    return None;
                }
                Some(
                    request
                        .get_all(name.as_ref())
                        .iter()
                        .map(|v| Box::from(v.as_bytes().trim_ascii()))
                        .collect(),
                )
            })
            .collect();
        Selector { values }
    }

    /// The selector of a resource with no `Vary`: one representation, and
    /// every request selects it.
    #[must_use]
    pub fn universal() -> Selector {
        Selector { values: Vec::new() }
    }

    /// Does this selector nominate nothing (i.e. belong to
    /// [`VarySpec::None`])?
    #[must_use]
    pub fn is_universal(&self) -> bool {
        self.values.is_empty()
    }

    /// What this selector is charged against the cache's total-byte budget.
    ///
    /// Value text — counted **twice**, because a stored variant's selector
    /// really is allocated twice: once in the variant and once in the LRU
    /// ordering index, which holds a full clone — plus per-field and
    /// per-value structure for both copies. Like every other term in
    /// [`crate::cache::accounted_bytes`], erring high is the only
    /// acceptable direction: selector values come straight off the request,
    /// so a cache that charged one copy of a large `Vary` value would
    /// under-count by the size of that value on every variant.
    #[must_use]
    pub fn accounted_bytes(&self) -> usize {
        self.values
            .iter()
            .map(|field| {
                SELECTOR_FIELD_OVERHEAD
                    + field.as_ref().map_or(0, |values| {
                        values
                            .iter()
                            .map(|v| SELECTOR_COPIES * v.len() + SELECTOR_VALUE_OVERHEAD)
                            .sum::<usize>()
                    })
            })
            .sum()
    }

    /// Rebuild the selecting request fields, so that a background
    /// revalidation can ask the origin about *this* representation rather
    /// than whichever one an unadorned request would return.
    ///
    /// Returns `None` when there is nothing to reproduce.
    #[must_use]
    pub fn to_headers(&self, vary: &VarySpec) -> Option<HeaderMap> {
        let fields = vary.fields();
        if fields.len() != self.values.len() || fields.is_empty() {
            return None;
        }
        let mut out = HeaderMap::with_capacity(fields.len());
        for (name, recorded) in fields.iter().zip(&self.values) {
            let (Some(values), Ok(name)) = (recorded, HeaderName::from_bytes(name.as_bytes()))
            else {
                continue;
            };
            for value in values {
                if let Ok(value) = HeaderValue::from_bytes(value) {
                    out.append(name.clone(), value);
                }
            }
        }
        (!out.is_empty()).then_some(out)
    }

    /// A short rendering for logs and diagnostics.
    #[must_use]
    pub fn describe(&self, vary: &VarySpec) -> String {
        if self.is_universal() {
            return "(universal)".to_string();
        }
        vary.fields()
            .iter()
            .zip(&self.values)
            .map(|(name, recorded)| match recorded {
                None => format!("{name}=<absent>"),
                Some(values) => {
                    let joined: Vec<String> = values
                        .iter()
                        .map(|v| String::from_utf8_lossy(v).into_owned())
                        .collect();
                    format!("{name}={:?}", joined.join(", "))
                }
            })
            .collect::<Vec<_>>()
            .join("; ")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn headers(pairs: &[(&str, &str)]) -> HeaderMap {
        let mut h = HeaderMap::new();
        for (k, v) in pairs {
            h.append(
                HeaderName::from_bytes(k.as_bytes()).unwrap(),
                HeaderValue::from_str(v).unwrap(),
            );
        }
        h
    }

    fn spec(names: &[&str]) -> VarySpec {
        VarySpec::Fields(names.iter().map(|n| Box::from(*n)).collect())
    }

    #[test]
    fn an_absent_vary_is_the_no_vary_schema() {
        assert_eq!(evaluate(&headers(&[])), Ok(VarySpec::None));
    }

    #[test]
    fn an_empty_vary_is_the_no_vary_schema_too() {
        assert_eq!(evaluate(&headers(&[("vary", "")])), Ok(VarySpec::None));
        assert_eq!(evaluate(&headers(&[("vary", " , ")])), Ok(VarySpec::None));
    }

    #[test]
    fn names_are_lowercased_deduplicated_and_order_insensitive() {
        let a = evaluate(&headers(&[("vary", "Accept, Accept-Language")])).unwrap();
        let b = evaluate(&headers(&[("vary", "accept-language,ACCEPT")])).unwrap();
        assert_eq!(a, b, "field-name order does not create a distinct schema");
        assert_eq!(a, spec(&["accept", "accept-language"]));

        assert_eq!(
            evaluate(&headers(&[("vary", "Accept, accept , ACCEPT")])).unwrap(),
            spec(&["accept"])
        );
    }

    #[test]
    fn repeated_field_lines_are_combined() {
        assert_eq!(
            evaluate(&headers(&[
                ("vary", "accept-encoding"),
                ("vary", "accept-language"),
            ]))
            .unwrap(),
            spec(&["accept-encoding", "accept-language"])
        );
    }

    #[test]
    fn a_wildcard_is_never_storable_wherever_it_appears() {
        for value in ["*", "accept, *", "*, accept-language"] {
            assert_eq!(
                evaluate(&headers(&[("vary", value)])),
                Err(VaryProblem::Asterisk),
                "{value:?}"
            );
        }
        // …including split across lines.
        assert_eq!(
            evaluate(&headers(&[("vary", "accept"), ("vary", "*")])),
            Err(VaryProblem::Asterisk)
        );
    }

    #[test]
    fn a_malformed_field_name_is_refused_rather_than_skipped() {
        for value in ["accept language", "a\"b", "acc(ept"] {
            assert_eq!(
                evaluate(&headers(&[("vary", value)])),
                Err(VaryProblem::Malformed),
                "{value:?}"
            );
        }
    }

    #[test]
    fn the_sensitive_denylist_refuses_storage_rather_than_dropping_the_field() {
        for value in [
            "Cookie",
            "Authorization",
            "Proxy-Authorization",
            "accept-language, cookie",
            "connection",
            "transfer-encoding",
        ] {
            assert_eq!(
                evaluate(&headers(&[("vary", value)])),
                Err(VaryProblem::Denied),
                "{value:?} must stop storage, not be silently dropped from the schema"
            );
        }
    }

    #[test]
    fn arbitrary_application_fields_are_ordinary_selectors() {
        for value in ["X-Radis-Test-Variant", "Origin", "Sec-CH-UA", "user-agent"] {
            assert!(
                evaluate(&headers(&[("vary", value)])).is_ok(),
                "{value:?} is a perfectly good selector"
            );
        }
    }

    #[test]
    fn absent_and_present_but_empty_are_different_selectors() {
        let vary = spec(&["x-v"]);
        let absent = Selector::for_request(&vary, &headers(&[]));
        let empty = Selector::for_request(&vary, &headers(&[("x-v", "")]));
        let filled = Selector::for_request(&vary, &headers(&[("x-v", "a")]));
        assert_ne!(absent, empty, "absent is not present-but-empty");
        assert_ne!(empty, filled);
        assert_ne!(absent, filled);
    }

    #[test]
    fn repeated_request_lines_keep_their_order() {
        let vary = spec(&["x-v"]);
        let ab = Selector::for_request(&vary, &headers(&[("x-v", "a"), ("x-v", "b")]));
        let ba = Selector::for_request(&vary, &headers(&[("x-v", "b"), ("x-v", "a")]));
        let joined = Selector::for_request(&vary, &headers(&[("x-v", "a, b")]));
        assert_ne!(ab, ba, "order is part of the recorded value");
        assert_ne!(ab, joined, "two lines are not one folded line");
    }

    #[test]
    fn surrounding_whitespace_is_trimmed_consistently() {
        let vary = spec(&["x-v"]);
        assert_eq!(
            Selector::for_request(&vary, &headers(&[("x-v", "a")])),
            Selector::for_request(&vary, &headers(&[("x-v", "  a\t")]))
        );
    }

    #[test]
    fn values_are_compared_as_bytes_with_no_semantic_canonicalization() {
        let vary = spec(&["accept-language"]);
        let one = Selector::for_request(&vary, &headers(&[("accept-language", "en;q=1.0")]));
        let two = Selector::for_request(&vary, &headers(&[("accept-language", "en")]));
        assert_ne!(one, two, "a conservative miss, never a wrong hit");

        let upper = Selector::for_request(&vary, &headers(&[("accept-language", "EN")]));
        assert_ne!(two, upper, "values are opaque bytes, not case-folded");
    }

    #[test]
    fn every_nominated_field_must_match() {
        let vary = spec(&["a", "b"]);
        let ab = Selector::for_request(&vary, &headers(&[("a", "1"), ("b", "2")]));
        let a_only = Selector::for_request(&vary, &headers(&[("a", "1")]));
        assert_ne!(ab, a_only);
        assert_eq!(
            ab,
            Selector::for_request(&vary, &headers(&[("b", "2"), ("a", "1"), ("c", "3")])),
            "unnominated fields do not participate"
        );
    }

    #[test]
    fn the_no_vary_schema_has_exactly_one_selector() {
        let vary = VarySpec::None;
        assert_eq!(
            Selector::for_request(&vary, &headers(&[("accept-language", "en")])),
            Selector::for_request(&vary, &headers(&[("accept-language", "fr")]))
        );
        assert!(Selector::for_request(&vary, &headers(&[])).is_universal());
    }

    #[test]
    fn selecting_fields_are_reproducible_for_a_background_refresh() {
        let vary = spec(&["x-v"]);
        let selector = Selector::for_request(&vary, &headers(&[("x-v", "a"), ("x-v", "b")]));
        let rebuilt = selector.to_headers(&vary).expect("two lines to reproduce");
        assert_eq!(
            rebuilt
                .get_all("x-v")
                .iter()
                .map(|v| v.to_str().unwrap())
                .collect::<Vec<_>>(),
            ["a", "b"]
        );
        // A round trip selects the same representation.
        assert_eq!(Selector::for_request(&vary, &rebuilt), selector);

        // An absent field is reproduced by *not* sending it.
        let absent = Selector::for_request(&vary, &headers(&[]));
        assert!(absent.to_headers(&vary).is_none());
        assert_eq!(Selector::for_request(&vary, &HeaderMap::new()), absent);
    }

    #[test]
    fn the_universal_selector_has_nothing_to_reproduce() {
        assert!(Selector::universal().to_headers(&VarySpec::None).is_none());
    }
}
