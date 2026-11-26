//! Storage policy: what a *shared* cache is allowed to do with a response.
//!
//! This module is the RFC 9111 / RFC 9213 half of the edge. It is pure —
//! headers in, a [`Decision`] out — so the interesting rules can be unit
//! tested without a socket in sight.
//!
//! # Precedence: one field governs, never two
//!
//! `CDN-Cache-Control` (RFC 9213) is a *targeted* cache-control field aimed
//! at CDN caches, and `radis-edge` is one, so its target list is exactly
//! `[CDN-Cache-Control]`. RFC 9213 §2.2 is unambiguous about what that
//! means:
//!
//! > […] the cache MUST select the first (in target-list order) field with
//! > a valid, non-empty value and use its value to determine the caching
//! > policy for the response, and it MUST ignore the `Cache-Control` and
//! > `Expires` header fields in that response […]
//!
//! So this module picks **one** governing field and reads the entire policy
//! out of it — storability, freshness lifetime, both stale windows, and the
//! revalidation flags:
//!
//! - a valid, non-empty `CDN-Cache-Control` governs alone, and
//!   `Cache-Control` is not consulted for *anything*, `no-store` included.
//!   RFC 9213 §3.1 spells that case out itself: `Cache-Control: no-store`
//!   beside `CDN-Cache-Control: max-age=600` means "the CDN may store this
//!   for ten minutes; nobody else may store it at all".
//! - a `CDN-Cache-Control` that is absent, empty, or unparseable is treated
//!   as not present (§2.1's error handling), and `Cache-Control` governs.
//!
//! There is no directive-level mixing in either direction: a stale window
//! on `Cache-Control` is invisible once `CDN-Cache-Control` governs, which
//! is why the profile's producers emit a self-contained targeted field
//! (`max-age` + `stale-while-revalidate` + `stale-if-error` together).
//!
//! # Two parsers, deliberately
//!
//! `Cache-Control` is parsed by RFC 9111 §5.2 rules: case-insensitive
//! directive names, quoted or bare arguments, unknown directives ignored.
//! The targeted field is parsed as an RFC 8941 **Dictionary**, because
//! RFC 9213 §2.1 defines it as one and warns in as many words that reusing
//! a `Cache-Control` parser for it "can introduce interoperability issues".
//! A syntactically invalid Dictionary is therefore not partially recovered:
//! the whole field is ignored and `Cache-Control` takes over.
//!
//! # What is decided elsewhere
//!
//! `Vary` is not a caching *directive* and is not read here. It describes
//! the response's **identity** — which of a resource's representations
//! these bytes are — rather than how long they may be reused, so it is
//! decided by [`vary`](crate::vary) and applied by the store, which is the
//! only place that knows what is already held under that primary key. A
//! response whose `Vary` this cache will not select on is refused there,
//! with its own `Cache-Status` `detail`.
//!
//! # Not implemented in v0
//!
//! Neither heuristic freshness nor the explicit `Expires` freshness source
//! is implemented. Storage requires max-age/s-maxage, except when no-cache
//! requires validation on every reuse. Expires-only responses are declined.

use std::time::Duration;

use http::HeaderMap;
use http::header::SET_COOKIE;

/// `Cache-Control`, RFC 9111.
pub const CACHE_CONTROL: &str = "cache-control";
/// `CDN-Cache-Control`, RFC 9213.
pub const CDN_CACHE_CONTROL: &str = "cdn-cache-control";

/// The cache directives parsed out of one header field.
///
/// Unknown directives are ignored, per RFC 9111 §5.2's extensibility rule.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Directives {
    /// The field was present at all (an empty value still counts).
    pub present: bool,
    /// `no-store`
    pub no_store: bool,
    /// `no-cache` (argument form is treated as the bare form: conservative).
    pub no_cache: bool,
    /// `private` (argument form is treated as the bare form: conservative).
    pub private: bool,
    /// `public`
    pub public: bool,
    /// `max-age=N`
    pub max_age: Option<u64>,
    /// `s-maxage=N`
    pub s_maxage: Option<u64>,
    /// Malformed legacy s-maxage restricts reuse but cannot authorize it.
    invalid_s_maxage: bool,
    /// `stale-while-revalidate=N` (RFC 5861)
    pub stale_while_revalidate: Option<u64>,
    /// `stale-if-error=N` (RFC 5861)
    pub stale_if_error: Option<u64>,
    /// `must-revalidate`
    pub must_revalidate: bool,
    /// Only a correctly formed directive grants authenticated-response reuse.
    /// Malformed argument forms still conservatively forbid stale serving.
    authorized_by_must_revalidate: bool,
    /// `proxy-revalidate` — same effect as `must-revalidate` for a shared cache.
    pub proxy_revalidate: bool,
    /// A *targeted* field's restrictive directive whose value has a type
    /// RFC 9213 §2.1 does not infer for it (`no-store=1`,
    /// `must-revalidate="yes"`, `private=1`), as the `Cache-Status` detail
    /// naming it. It parsed as a Dictionary member, so the field still
    /// governs; it simply is not a restriction this cache can read.
    mistyped_restriction: Option<&'static str>,
}

impl Directives {
    /// Parse every occurrence of `name` in `headers` as one combined
    /// comma-separated directive list (RFC 9110 §5.3 field combining).
    #[must_use]
    pub fn parse(headers: &HeaderMap, name: &str) -> Self {
        let mut d = Directives::default();
        let mut seen = std::collections::HashSet::new();
        for value in headers.get_all(name) {
            d.present = true;
            let text = String::from_utf8_lossy(value.as_bytes());
            d.absorb(&text, &mut seen);
        }
        d
    }

    fn absorb(&mut self, text: &str, seen: &mut std::collections::HashSet<String>) {
        for raw in split_directives(text) {
            let (name, arg) = match raw.split_once('=') {
                Some((n, a)) => (n.trim(), Some(unquote(a.trim()))),
                None => (raw.trim(), None),
            };
            let lower = name.to_ascii_lowercase();
            let secs = || arg.as_deref().and_then(crate::headers::parse_delta_seconds);
            // RFC 9111 §4.2.1 permits the first freshness value. Keep that
            // policy across field lines, including an invalid first value.
            // Targeted dictionaries have their own parser and semantics.
            if matches!(
                lower.as_str(),
                "max-age" | "s-maxage" | "stale-while-revalidate" | "stale-if-error"
            ) && !seen.insert(lower.clone())
            {
                continue;
            }
            match lower.as_str() {
                "no-store" => self.no_store = true,
                "no-cache" => self.no_cache = true,
                "private" => self.private = true,
                "public" => self.public |= arg.is_none(),
                "must-revalidate" => {
                    self.must_revalidate = true;
                    self.authorized_by_must_revalidate |= arg.is_none();
                }
                "proxy-revalidate" => self.proxy_revalidate = true,
                "max-age" => self.max_age = secs(),
                "s-maxage" => {
                    // A present but malformed shared freshness value must not
                    // fall back to a potentially long browser max-age.
                    self.invalid_s_maxage = secs().is_none();
                    self.s_maxage = Some(secs().unwrap_or(0));
                }
                "stale-while-revalidate" => self.stale_while_revalidate = secs(),
                "stale-if-error" => self.stale_if_error = secs(),
                _ => {}
            }
        }
    }

    /// Parse a *targeted* cache-control field (RFC 9213) as the RFC 8941
    /// Dictionary it is defined to be.
    ///
    /// Returns `None` when the field is absent, empty, or not a
    /// syntactically valid Dictionary — the three cases RFC 9213 §2.1
    /// collapses into "behave as if the field were not present". Repeated
    /// field lines are combined first (RFC 9110 §5.3).
    ///
    /// Individual directives whose value violates the type RFC 9213 §2.1
    /// infers for them (`max-age=abc`, `max-age=-1`) are dropped without
    /// invalidating the field, which is the difference between "this
    /// directive is not something I can consume" and "this field is not a
    /// Dictionary". A mistyped value never activates a directive — `"yes"`
    /// and `1` are not Boolean true — and for the five *restrictive* ones
    /// it is also recorded, so that [`evaluate`] can decline storage rather
    /// than silently read a restriction the origin wrote as permission.
    #[must_use]
    pub fn parse_targeted(headers: &HeaderMap, name: &str) -> Option<Directives> {
        if !headers.contains_key(name) {
            return None;
        }
        let mut combined = String::new();
        for value in headers.get_all(name) {
            let text = value.to_str().ok()?;
            if !combined.is_empty() {
                combined.push_str(", ");
            }
            combined.push_str(text);
        }

        let parsed = parse_dictionary(&combined)?;
        if parsed.members_seen == 0 {
            // RFC 9213 §2.1: an empty targeted field is ignored.
            return None;
        }

        let mut d = Directives {
            present: true,
            ..Directives::default()
        };
        for (key, value) in parsed.cache_directives {
            // RFC 8941 values are already lowercase by grammar; no folding.
            let flag = matches!(value, ItemValue::Boolean(true));
            // `no-cache` and `private` may name specific fields
            // (RFC 9111 §5.2.2.4/§5.2.2.7). Both forms are treated as the
            // bare form, which is the conservative reading.
            let flag_or_field_list = flag || matches!(value, ItemValue::String);
            let secs = match value {
                ItemValue::Integer(n) if n >= 0 => u64::try_from(n).ok(),
                _ => None,
            };
            // RFC 9213 §2.1's inferred types: Boolean for the flags, and a
            // String field list as well for `no-cache` and `private`. `?0`
            // is the right type with a false value, which is why bhv-15's
            // last-wins `no-store=?0` is not caught here. The last value of
            // a repeated key is the only one considered (RFC 8941 §4.2).
            let mistyped = match key.as_str() {
                "no-store" if !matches!(value, ItemValue::Boolean(_)) => Some("mistyped-no-store"),
                "must-revalidate" if !matches!(value, ItemValue::Boolean(_)) => {
                    Some("mistyped-must-revalidate")
                }
                "proxy-revalidate" if !matches!(value, ItemValue::Boolean(_)) => {
                    Some("mistyped-proxy-revalidate")
                }
                "no-cache" if !matches!(value, ItemValue::Boolean(_) | ItemValue::String) => {
                    Some("mistyped-no-cache")
                }
                "private" if !matches!(value, ItemValue::Boolean(_) | ItemValue::String) => {
                    Some("mistyped-private")
                }
                _ => None,
            };
            d.mistyped_restriction = d.mistyped_restriction.or(mistyped);
            match key.as_str() {
                "no-store" => d.no_store |= flag,
                "no-cache" => d.no_cache |= flag_or_field_list,
                "private" => d.private |= flag_or_field_list,
                "public" => d.public |= flag,
                "must-revalidate" => {
                    d.must_revalidate |= flag;
                    d.authorized_by_must_revalidate |= flag;
                }
                "proxy-revalidate" => d.proxy_revalidate |= flag,
                "max-age" => d.max_age = secs.or(d.max_age),
                "s-maxage" => d.s_maxage = secs.or(d.s_maxage),
                "stale-while-revalidate" => {
                    d.stale_while_revalidate = secs.or(d.stale_while_revalidate);
                }
                "stale-if-error" => d.stale_if_error = secs.or(d.stale_if_error),
                _ => {}
            }
        }
        Some(d)
    }

    /// Does this directive set forbid a *shared* cache from revalidating
    /// lazily (i.e. from ever serving a stale copy)?
    #[must_use]
    pub fn forbids_stale(&self) -> bool {
        // RFC 9111 §5.2.2.10 gives `s-maxage` the proxy-revalidate effect
        // even when that directive is not written separately.
        self.must_revalidate || self.proxy_revalidate || self.s_maxage.is_some()
    }

    /// Does this response explicitly permit shared-cache reuse of a response
    /// to a request carrying `Authorization` (RFC 9111 §3.5)?
    ///
    /// `proxy-revalidate` is deliberately absent: it constrains stale reuse,
    /// but §3.5 names only `must-revalidate`, `public`, and `s-maxage` as the
    /// permissions that lift the authenticated-response restriction.
    #[must_use]
    pub fn permits_authorized_reuse(&self) -> bool {
        self.public
            || self.authorized_by_must_revalidate
            || (self.s_maxage.is_some() && !self.invalid_s_maxage)
    }
}

/// As much of an RFC 8941 bare item as a cache directive can care about.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ItemValue {
    /// `?1` / `?0`, or a bare key (which is `?1` by definition).
    Boolean(bool),
    /// An Integer, the type RFC 9213 §2.1 infers for `max-age` and friends.
    Integer(i64),
    /// A String — the shape `no-cache="a, b"` takes.
    String,
    /// A Decimal, Token, Byte Sequence, or Inner List: syntactically fine,
    /// but not a value any directive this cache implements can use.
    Other,
}

/// Parse an RFC 8941 Dictionary (§4.2.2), keeping only what a cache
/// directive list can carry.
///
/// Returns `None` on any syntax error. Parameters are parsed for validity
/// and then discarded, per RFC 9213 §2.1 ("Parameters received on cache
/// directives are to be ignored"). A repeated key keeps the last value, as
/// RFC 8941 requires.
struct ParsedDictionary {
    /// Every syntactically valid member, including extensions this cache
    /// does not implement. Needed to distinguish an empty field from a valid
    /// field containing only unknown directives (RFC 9213 §2.1).
    members_seen: usize,
    /// Only the bounded set of directive names this cache can consume.
    /// Unknown extensions still parse fully, but retaining every one would
    /// make origin-controlled header memory proportional to member count.
    cache_directives: Vec<(String, ItemValue)>,
}

fn parse_dictionary(input: &str) -> Option<ParsedDictionary> {
    let mut p = SfParser::new(input);
    p.skip_sp();
    let mut out: Vec<(String, ItemValue)> = Vec::new();
    let mut members_seen = 0usize;
    while !p.done() {
        let key = p.key()?;
        let value = if p.eat(b'=') {
            p.item_or_inner_list()?
        } else {
            p.parameters()?;
            ItemValue::Boolean(true)
        };
        members_seen += 1;

        // Only ten names can affect this implementation. Earlier code kept
        // every unknown extension in a Vec and linearly searched it for each
        // new member, making a valid Dictionary of distinct unknown keys
        // O(n²). Parse and validate them, as RFC 8941 requires, but retain
        // only the bounded relevant set; duplicate known keys still keep the
        // last value.
        if is_cache_directive(key) {
            match out.iter_mut().find(|(known, _)| known == key) {
                Some(slot) => slot.1 = value,
                None => out.push((key.to_owned(), value)),
            }
        }
        p.skip_ows();
        if p.done() {
            return Some(ParsedDictionary {
                members_seen,
                cache_directives: out,
            });
        }
        if !p.eat(b',') {
            return None;
        }
        p.skip_ows();
        if p.done() {
            // A trailing comma is a parse error (RFC 8941 §4.2.2 step 2.8).
            return None;
        }
    }
    Some(ParsedDictionary {
        members_seen,
        cache_directives: out,
    })
}

fn is_cache_directive(key: &str) -> bool {
    matches!(
        key,
        "no-store"
            | "no-cache"
            | "private"
            | "public"
            | "must-revalidate"
            | "proxy-revalidate"
            | "max-age"
            | "s-maxage"
            | "stale-while-revalidate"
            | "stale-if-error"
    )
}

struct SfParser<'a> {
    bytes: &'a [u8],
    at: usize,
}

impl<'a> SfParser<'a> {
    fn new(input: &'a str) -> SfParser<'a> {
        SfParser {
            bytes: input.as_bytes(),
            at: 0,
        }
    }

    fn done(&self) -> bool {
        self.at >= self.bytes.len()
    }

    fn peek(&self) -> Option<u8> {
        self.bytes.get(self.at).copied()
    }

    fn eat(&mut self, b: u8) -> bool {
        if self.peek() == Some(b) {
            self.at += 1;
            return true;
        }
        false
    }

    fn skip_sp(&mut self) {
        while self.peek() == Some(b' ') {
            self.at += 1;
        }
    }

    fn skip_ows(&mut self) {
        while matches!(self.peek(), Some(b' ' | b'\t')) {
            self.at += 1;
        }
    }

    /// RFC 8941 §4.2.3.3: `lcalpha / "*"` then `lcalpha / DIGIT / "_-.*"`.
    fn key(&mut self) -> Option<&'a str> {
        let start = self.at;
        match self.peek()? {
            b'a'..=b'z' | b'*' => self.at += 1,
            _ => return None,
        }
        while let Some(b) = self.peek() {
            match b {
                b'a'..=b'z' | b'0'..=b'9' | b'_' | b'-' | b'.' | b'*' => self.at += 1,
                _ => break,
            }
        }
        std::str::from_utf8(&self.bytes[start..self.at]).ok()
    }

    fn item_or_inner_list(&mut self) -> Option<ItemValue> {
        if self.peek() == Some(b'(') {
            self.inner_list()?;
            return Some(ItemValue::Other);
        }
        let value = self.bare_item()?;
        self.parameters()?;
        Some(value)
    }

    /// RFC 8941 §4.2.1.2. Accepted for validity's sake; no cache directive
    /// takes one.
    fn inner_list(&mut self) -> Option<()> {
        self.at += 1; // "("
        loop {
            self.skip_sp();
            if self.eat(b')') {
                self.parameters()?;
                return Some(());
            }
            if self.done() {
                return None;
            }
            self.bare_item()?;
            self.parameters()?;
            match self.peek() {
                Some(b' ' | b')') => {}
                _ => return None,
            }
        }
    }

    /// RFC 8941 §4.2.3.2. Values are validated, then thrown away.
    fn parameters(&mut self) -> Option<()> {
        while self.peek() == Some(b';') {
            self.at += 1;
            self.skip_sp();
            self.key()?;
            if self.eat(b'=') {
                self.bare_item()?;
            }
        }
        Some(())
    }

    fn bare_item(&mut self) -> Option<ItemValue> {
        match self.peek()? {
            b'-' | b'0'..=b'9' => self.number(),
            b'"' => self.string(),
            b':' => self.byte_sequence(),
            b'?' => self.boolean(),
            b'*' | b'A'..=b'Z' | b'a'..=b'z' => self.token(),
            _ => None,
        }
    }

    /// RFC 8941 §4.2.4.
    fn number(&mut self) -> Option<ItemValue> {
        let start = self.at;
        self.eat(b'-');
        let digits_start = self.at;
        let mut dot: Option<usize> = None;
        while let Some(b) = self.peek() {
            match b {
                b'0'..=b'9' => self.at += 1,
                b'.' if dot.is_none() && self.at > digits_start => {
                    dot = Some(self.at);
                    self.at += 1;
                }
                _ => break,
            }
        }
        if self.at == digits_start {
            return None;
        }
        let text = std::str::from_utf8(&self.bytes[start..self.at]).ok()?;
        match dot {
            Some(dot_at) => {
                // Decimal: at most 12 integer digits and 1-3 fractional.
                let int_digits = dot_at - digits_start;
                let frac_digits = self.at - dot_at - 1;
                if int_digits > 12 || !(1..=3).contains(&frac_digits) {
                    return None;
                }
                Some(ItemValue::Other)
            }
            None => {
                if self.at - digits_start > 15 {
                    return None;
                }
                Some(ItemValue::Integer(text.parse().ok()?))
            }
        }
    }

    /// RFC 8941 §4.2.5.
    fn string(&mut self) -> Option<ItemValue> {
        self.at += 1; // opening quote
        while let Some(b) = self.peek() {
            self.at += 1;
            match b {
                b'\\' => match self.peek()? {
                    b'"' | b'\\' => self.at += 1,
                    _ => return None,
                },
                b'"' => return Some(ItemValue::String),
                0x20..=0x7e => {}
                _ => return None,
            }
        }
        None
    }

    /// RFC 8941 §4.2.7. The alphabet alone is not enough: the parsing
    /// algorithm requires successful RFC 4648 base64 decoding.
    fn byte_sequence(&mut self) -> Option<ItemValue> {
        self.at += 1; // opening colon
        let content_start = self.at;
        while let Some(b) = self.peek() {
            self.at += 1;
            match b {
                b':' => {
                    return decodable_base64(&self.bytes[content_start..self.at - 1])
                        .then_some(ItemValue::Other);
                }
                b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'+' | b'/' | b'=' => {}
                _ => return None,
            }
        }
        None
    }

    /// RFC 8941 §4.2.8.
    fn boolean(&mut self) -> Option<ItemValue> {
        self.at += 1; // "?"
        match self.peek()? {
            b'0' => {
                self.at += 1;
                Some(ItemValue::Boolean(false))
            }
            b'1' => {
                self.at += 1;
                Some(ItemValue::Boolean(true))
            }
            _ => None,
        }
    }

    /// RFC 8941 §4.2.6.
    fn token(&mut self) -> Option<ItemValue> {
        self.at += 1; // ALPHA / "*"
        while let Some(b) = self.peek() {
            let tchar = b.is_ascii_alphanumeric()
                || matches!(
                    b,
                    b'!' | b'#'
                        | b'$'
                        | b'%'
                        | b'&'
                        | b'\''
                        | b'*'
                        | b'+'
                        | b'-'
                        | b'.'
                        | b'^'
                        | b'_'
                        | b'`'
                        | b'|'
                        | b'~'
                        | b':'
                        | b'/'
                );
            if tchar {
                self.at += 1;
            } else {
                break;
            }
        }
        Some(ItemValue::Other)
    }
}

/// Whether a Byte Sequence has a decodable RFC 4648 base64 shape. RFC 8941
/// permits omitted padding and asks receivers not to reject non-zero pad
/// bits, but a one-symbol remainder, misplaced padding, or excess padding
/// still cannot decode.
fn decodable_base64(encoded: &[u8]) -> bool {
    let mut data_len = 0usize;
    let mut padding_len = 0usize;
    let mut saw_padding = false;

    for &byte in encoded {
        if byte == b'=' {
            saw_padding = true;
            padding_len += 1;
        } else if byte.is_ascii_alphanumeric() || matches!(byte, b'+' | b'/') {
            if saw_padding {
                return false;
            }
            data_len += 1;
        } else {
            return false;
        }
    }

    if data_len % 4 == 1 || padding_len > 2 {
        return false;
    }
    match padding_len {
        0 => true,
        1 => data_len % 4 == 3 && encoded.len().is_multiple_of(4),
        2 => data_len % 4 == 2 && encoded.len().is_multiple_of(4),
        _ => false,
    }
}

/// Split a directive list on commas that are not inside a quoted string.
fn split_directives(text: &str) -> Vec<&str> {
    let bytes = text.as_bytes();
    let mut parts = Vec::new();
    let mut start = 0usize;
    let mut in_quotes = false;
    let mut escaped = false;
    for (i, &b) in bytes.iter().enumerate() {
        if escaped {
            escaped = false;
            continue;
        }
        match b {
            b'\\' if in_quotes => escaped = true,
            b'"' => in_quotes = !in_quotes,
            b',' if !in_quotes => {
                parts.push(&text[start..i]);
                start = i + 1;
            }
            _ => {}
        }
    }
    parts.push(&text[start..]);
    parts.into_iter().filter(|p| !p.trim().is_empty()).collect()
}

fn unquote(s: &str) -> String {
    let bytes = s.as_bytes();
    if bytes.len() >= 2 && bytes[0] == b'"' && bytes[bytes.len() - 1] == b'"' {
        let inner = &s[1..s.len() - 1];
        inner.replace("\\\"", "\"").replace("\\\\", "\\")
    } else {
        s.to_string()
    }
}

/// What the request itself says about cacheability.
#[derive(Debug, Clone, Copy, Default)]
pub struct RequestFacts {
    /// The request carried `Authorization` (RFC 9111 §3.5 restricts what a
    /// shared cache may store for those).
    pub has_authorization: bool,
    /// The request carried `Cache-Control: no-store`.
    pub no_store: bool,
}

/// What to do with a response the origin just produced.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Decision {
    /// Store it, with these freshness parameters.
    Store(StorePlan),
    /// Do not store it. The payload is a short, stable reason, emitted as
    /// the `detail` parameter of `Cache-Status` so operators can see *why*
    /// something is not being cached.
    Bypass(&'static str),
}

/// Is this [`Decision::Bypass`] reason a statement about the *request*
/// rather than about the response?
///
/// It matters when a cache is deciding what to do with a copy it already
/// holds. "This response says `no-store`" means the copy is obsolete and
/// should go; "this request carried `Authorization`" means only that *this*
/// client may not have caused a store, and says nothing about the entry
/// every other client is entitled to.
#[must_use]
pub fn is_request_scoped(reason: &str) -> bool {
    matches!(reason, "authorization" | "request-no-store")
}

/// Freshness parameters for a response that will be stored.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StorePlan {
    /// Freshness lifetime for this (shared) cache.
    pub ttl: Duration,
    /// `stale-while-revalidate` window beyond `ttl`.
    pub swr: Option<Duration>,
    /// `stale-if-error` window beyond `ttl`.
    pub sie: Option<Duration>,
    /// The origin forbade serving a stale copy past `ttl`
    /// (`must-revalidate`/`proxy-revalidate`).
    pub must_revalidate: bool,
    /// The origin forbade reuse without successful validation *at all*
    /// (`no-cache`), which is a strictly stronger statement than
    /// `must_revalidate`: it applies while the response is still within its
    /// freshness lifetime, and it leaves no stale window open either. It is
    /// also not `no-store` — the response may be held, it just may not be
    /// reused unvalidated.
    pub requires_validation: bool,
}

/// The field this cache's policy came out of, for the record.
///
/// RFC 9213 §2.2 makes this a single choice rather than a blend, so it is
/// worth naming: everything in the resulting [`StorePlan`] came from one
/// field and nothing from the other.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Governing {
    /// A valid, non-empty `CDN-Cache-Control`. `Cache-Control` and
    /// `Expires` were ignored entirely.
    Targeted,
    /// `CDN-Cache-Control` was absent, empty, or unparseable.
    CacheControl,
}

/// Pick the field that governs this response's caching policy, per
/// RFC 9213 §2.2, and parse it.
#[must_use]
pub fn governing_directives(headers: &HeaderMap) -> (Governing, Directives) {
    match Directives::parse_targeted(headers, CDN_CACHE_CONTROL) {
        Some(cdn) => (Governing::Targeted, cdn),
        None => (
            Governing::CacheControl,
            Directives::parse(headers, CACHE_CONTROL),
        ),
    }
}

/// Decide whether a response may be stored by this shared cache, and for
/// how long.
///
/// `status` is the response status; only `200 OK` is storable in v0.
#[must_use]
pub fn evaluate(req: RequestFacts, status: u16, headers: &HeaderMap) -> Decision {
    if req.no_store {
        return Decision::Bypass("request-no-store");
    }
    if status != 200 {
        return Decision::Bypass("status");
    }

    // One field governs the whole policy — RFC 9213 §2.2. When that field
    // is `CDN-Cache-Control`, a `no-store` on `Cache-Control` is not merely
    // outranked, it is unread: that is RFC 9213 §3.1's own worked example
    // ("CDN may store, others must not").
    let (_source, governing) = governing_directives(headers);

    if governing.no_store {
        return Decision::Bypass("no-store");
    }
    if governing.private {
        return Decision::Bypass("private");
    }
    if let Some(detail) = governing.mistyped_restriction {
        // Defensive reference-edge policy, not a profile rule: a known
        // restriction written with the wrong value type is not read as if
        // it were absent — that would turn it into permission — nor as if it
        // had parsed, and `Cache-Control` is not consulted instead (the
        // targeted field still governs). This cache declines to store or
        // reuse under that policy and says which directive it could not
        // read. Unknown extensions are not covered: they carry no
        // restriction this cache knows about.
        return Decision::Bypass(detail);
    }
    if headers.contains_key(SET_COOKIE) {
        // RFC 9111 §7.3: a shared cache must not leak one user's cookies to
        // another. v0 refuses rather than trying to strip.
        return Decision::Bypass("set-cookie");
    }
    if req.has_authorization && !governing.permits_authorized_reuse() {
        // RFC 9111 §3.5.
        return Decision::Bypass("authorization");
    }

    // Freshness: `s-maxage` outranks `max-age` for a shared cache.
    //
    // A `no-cache` response is the one case where a missing freshness
    // lifetime is not disqualifying: it may never be reused unvalidated
    // anyway, so there is nothing for a lifetime to license, and holding
    // the bytes is what makes the next request a cheap `304` instead of a
    // full transfer (RFC 9111 §5.2.2.4 — "no-cache" restricts *reuse*, not
    // storage; that is `no-store`'s job).
    let ttl_secs = match governing.s_maxage.or(governing.max_age) {
        Some(secs) => secs,
        None if governing.no_cache => 0,
        None => return Decision::Bypass("no-freshness"),
    };

    Decision::Store(StorePlan {
        ttl: Duration::from_secs(ttl_secs),
        // No cross-field inheritance: a stale window the governing field
        // does not carry does not apply, however loudly the other field
        // declares one.
        swr: governing.stale_while_revalidate.map(Duration::from_secs),
        sie: governing.stale_if_error.map(Duration::from_secs),
        must_revalidate: governing.forbids_stale(),
        requires_validation: governing.no_cache,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn oversized_delta_seconds_preserve_directive_presence_and_restrictions() {
        let h = headers(&[(
            "cache-control",
            "max-age=60, s-maxage=18446744073709551616, stale-while-revalidate=18446744073709551616, stale-if-error=18446744073709551616",
        )]);
        let d = Directives::parse(&h, CACHE_CONTROL);
        assert_eq!(d.s_maxage, Some(u64::MAX));
        assert_eq!(d.stale_while_revalidate, Some(u64::MAX));
        assert_eq!(d.stale_if_error, Some(u64::MAX));
        let Decision::Store(plan) = evaluate(RequestFacts::default(), 200, &h) else {
            panic!("the numeric directives remain valid");
        };
        assert_eq!(plan.ttl, Duration::from_secs(u64::MAX));
        assert!(
            plan.must_revalidate,
            "s-maxage still requires revalidation when stale"
        );
    }

    #[test]
    fn malformed_permissions_do_not_authorize_shared_storage() {
        let req = RequestFacts {
            has_authorization: true,
            no_store: false,
        };
        for flag in ["public=bogus", "public=\"\"", "must-revalidate=bogus"] {
            let cc = format!("max-age=60, {flag}");
            assert_eq!(
                evaluate(req, 200, &headers(&[(CACHE_CONTROL, &cc)])),
                Decision::Bypass("authorization")
            );
        }
        for flag in ["public", "must-revalidate"] {
            let cc = format!("max-age=60, {flag}");
            for field in [CACHE_CONTROL, CDN_CACHE_CONTROL] {
                assert!(matches!(
                    evaluate(req, 200, &headers(&[(field, &cc)])),
                    Decision::Store(_)
                ));
            }
        }
        assert!(
            plan(&[(CACHE_CONTROL, "max-age=60, must-revalidate=bogus")]).must_revalidate,
            "a malformed restriction still conservatively forbids stale serving"
        );
    }

    #[test]
    fn ordinary_duplicate_freshness_uses_the_first_value_across_lines() {
        for (first, second) in [("0", "60"), ("60", "0")] {
            let cc = format!("max-age={first}, max-age={second}");
            assert_eq!(
                plan(&[(CACHE_CONTROL, &cc)]).ttl.as_secs().to_string(),
                first
            );
            let first_line = format!("max-age={first}");
            let second_line = format!("max-age={second}");
            assert_eq!(
                plan(&[(CACHE_CONTROL, &first_line), (CACHE_CONTROL, &second_line)])
                    .ttl
                    .as_secs()
                    .to_string(),
                first
            );
        }
        assert_eq!(
            bypass(&[(CACHE_CONTROL, "max-age=invalid, max-age=60")]),
            "no-freshness"
        );
        assert_eq!(bypass(&[(CACHE_CONTROL, "max-age=+60")]), "no-freshness");
        // The targeted dictionary deliberately retains its last-wins rule.
        assert_eq!(
            plan(&[(CDN_CACHE_CONTROL, "max-age=0, max-age=60")])
                .ttl
                .as_secs(),
            60
        );
    }

    fn headers(pairs: &[(&str, &str)]) -> HeaderMap {
        let mut h = HeaderMap::new();
        for (k, v) in pairs {
            h.append(
                http::header::HeaderName::from_bytes(k.as_bytes()).unwrap(),
                v.parse::<http::HeaderValue>().unwrap(),
            );
        }
        h
    }

    fn plan(pairs: &[(&str, &str)]) -> StorePlan {
        match evaluate(RequestFacts::default(), 200, &headers(pairs)) {
            Decision::Store(p) => p,
            Decision::Bypass(r) => panic!("expected store, got bypass: {r}"),
        }
    }

    fn bypass(pairs: &[(&str, &str)]) -> &'static str {
        match evaluate(RequestFacts::default(), 200, &headers(pairs)) {
            Decision::Store(p) => panic!("expected bypass, got store: {p:?}"),
            Decision::Bypass(r) => r,
        }
    }

    #[test]
    fn plain_max_age_is_the_freshness_lifetime() {
        assert_eq!(
            plan(&[("cache-control", "public, max-age=30")]).ttl,
            Duration::from_secs(30)
        );
    }

    #[test]
    fn cdn_cache_control_outranks_cache_control_for_ttl() {
        let p = plan(&[
            ("cache-control", "public, max-age=30"),
            ("cdn-cache-control", "max-age=600"),
        ]);
        assert_eq!(p.ttl, Duration::from_secs(600));
    }

    #[test]
    fn malformed_shared_freshness_cannot_fall_back_or_authorize_credentials() {
        for value in ["bad", "-1", "", "1.5"] {
            let field = format!("max-age=300, s-maxage={value}, stale-if-error=60");
            let p = plan(&[("cache-control", &field)]);
            assert_eq!(p.ttl, Duration::ZERO);
            assert!(p.must_revalidate);
            let mut headers = HeaderMap::new();
            headers.insert("cache-control", field.parse().unwrap());
            assert!(!Directives::parse(&headers, "cache-control").permits_authorized_reuse());
        }
    }

    #[test]
    fn s_maxage_outranks_max_age_for_a_shared_cache() {
        assert_eq!(
            plan(&[("cache-control", "public, max-age=30, s-maxage=90")]).ttl,
            Duration::from_secs(90)
        );
    }

    #[test]
    fn a_valid_targeted_field_governs_the_whole_policy_alone() {
        // RFC 9213 §2.2: the targeted field decides everything and
        // `Cache-Control` is ignored — including the stale windows on it.
        let p = plan(&[
            (
                "cache-control",
                "public, max-age=30, stale-while-revalidate=300, stale-if-error=86400, must-revalidate",
            ),
            ("cdn-cache-control", "max-age=600"),
        ]);
        assert_eq!(p.ttl, Duration::from_secs(600));
        assert_eq!(p.swr, None, "no stale window is inherited across fields");
        assert_eq!(p.sie, None);
        assert!(!p.must_revalidate);
    }

    #[test]
    fn stale_windows_come_from_the_targeted_field_when_it_carries_them() {
        // What a conformant RADIS producer emits: a self-contained
        // `CDN-Cache-Control`.
        let p = plan(&[
            (
                "cache-control",
                "public, max-age=30, stale-while-revalidate=5, stale-if-error=5",
            ),
            (
                "cdn-cache-control",
                "max-age=600, stale-while-revalidate=60, stale-if-error=86400",
            ),
        ]);
        assert_eq!(p.ttl, Duration::from_secs(600));
        assert_eq!(p.swr, Some(Duration::from_secs(60)));
        assert_eq!(p.sie, Some(Duration::from_secs(86400)));
    }

    #[test]
    fn must_revalidate_on_the_targeted_field_is_honored() {
        assert!(plan(&[("cdn-cache-control", "max-age=600, must-revalidate")]).must_revalidate);
        assert!(plan(&[("cdn-cache-control", "max-age=600, proxy-revalidate")]).must_revalidate);
        // …and one on `Cache-Control` alone still is, when it governs.
        assert!(plan(&[("cache-control", "public, max-age=30, must-revalidate")]).must_revalidate);
    }

    #[test]
    fn the_rfc_9213_no_store_example_is_stored_by_this_cache() {
        // RFC 9213 §3.1, verbatim: "These header fields would instruct a
        // CDN cache to consider the response fresh for 600 seconds, while
        // all other caches would be prevented from storing it."
        let p = plan(&[
            ("cdn-cache-control", "max-age=600"),
            ("cache-control", "no-store"),
        ]);
        assert_eq!(p.ttl, Duration::from_secs(600));
    }

    #[test]
    fn no_store_on_the_targeted_field_is_what_stops_this_cache() {
        // RFC 9213 §3.1's other example: `CDN-Cache-Control: none` is not a
        // registered directive, so it is ignored, and the field is valid
        // and non-empty, so `Cache-Control: no-store` is never read — the
        // response is storable but has no freshness lifetime.
        assert_eq!(
            bypass(&[("cache-control", "no-store"), ("cdn-cache-control", "none"),]),
            "no-freshness"
        );
        // Saying it in the targeted field is what stops us.
        assert_eq!(
            bypass(&[
                ("cache-control", "public, max-age=600"),
                ("cdn-cache-control", "no-store"),
            ]),
            "no-store"
        );
    }

    #[test]
    fn an_unparseable_targeted_field_falls_back_to_cache_control() {
        // RFC 9213 §2.1: "If a targeted field in a given response is empty,
        // or a parsing error is encountered, that field MUST be ignored by
        // the cache."
        for bad in [
            "",                       // empty
            "  ",                     // empty after whitespace
            "max-age=600,",           // trailing comma
            ",max-age=600",           // leading comma
            "MAX-AGE=600",            // keys are lowercase in RFC 8941
            "max-age=\"600",          // unterminated string
            "max-age=600 s-maxage=1", // missing comma
            "=600",                   // no key
            "max-age=",               // no value
        ] {
            let p = plan(&[
                ("cache-control", "public, max-age=30, stale-if-error=99"),
                ("cdn-cache-control", bad),
            ]);
            assert_eq!(
                p.ttl,
                Duration::from_secs(30),
                "{bad:?} must be ignored in favour of Cache-Control"
            );
            assert_eq!(p.sie, Some(Duration::from_secs(99)));
        }
    }

    #[test]
    fn a_valid_but_useless_targeted_field_does_not_fall_back() {
        // The distinction that matters: "I cannot parse this field" falls
        // back, "I parsed it and it says nothing about freshness" does not.
        assert_eq!(
            bypass(&[
                ("cache-control", "public, max-age=30"),
                ("cdn-cache-control", "max-age"), // Boolean true, not an integer
            ]),
            "no-freshness"
        );
        assert_eq!(
            bypass(&[
                ("cache-control", "public, max-age=30"),
                ("cdn-cache-control", "max-age=abc"),
            ]),
            "no-freshness"
        );
        assert_eq!(
            bypass(&[
                ("cache-control", "public, max-age=30"),
                ("cdn-cache-control", "max-age=-1"),
            ]),
            "no-freshness"
        );
    }

    #[test]
    fn targeted_field_lines_are_combined_and_parameters_ignored() {
        let p = plan(&[
            ("cdn-cache-control", "max-age=600;experiment=1"),
            ("cdn-cache-control", "stale-if-error=60"),
        ]);
        assert_eq!(p.ttl, Duration::from_secs(600));
        assert_eq!(p.sie, Some(Duration::from_secs(60)));
    }

    #[test]
    fn targeted_directives_parse_as_structured_field_types() {
        let d = Directives::parse_targeted(
            &headers(&[(
                "cdn-cache-control",
                "max-age=600, no-cache=\"set-cookie\", public, must-revalidate=?0, private=?1",
            )]),
            CDN_CACHE_CONTROL,
        )
        .expect("valid dictionary");
        assert_eq!(d.max_age, Some(600));
        assert!(
            d.no_cache,
            "the field-list form is treated as the bare form"
        );
        assert!(d.public);
        assert!(!d.must_revalidate, "?0 is an explicit no");
        assert!(d.private);
    }

    #[test]
    fn a_mistyped_restriction_in_a_targeted_field_declines_storage() {
        // RFC 9213 §2.1 infers Boolean for these flags, plus a String field
        // list for `no-cache` and `private`, and says consumers SHOULD NOT
        // consume other values. `"yes"` and `1` are not Boolean true, so the
        // restriction is not active — and this cache does not read that as
        // permission either: it declines to store under the policy, names
        // the directive, and does not fall back to `Cache-Control`.
        for (member, detail) in [
            ("no-store=1", "mistyped-no-store"),
            ("no-store=\"yes\"", "mistyped-no-store"),
            ("no-store=yes", "mistyped-no-store"),
            ("must-revalidate=\"yes\"", "mistyped-must-revalidate"),
            ("must-revalidate=1.0", "mistyped-must-revalidate"),
            ("proxy-revalidate=1", "mistyped-proxy-revalidate"),
            ("private=1", "mistyped-private"),
            ("private=(\"set-cookie\")", "mistyped-private"),
            ("no-cache=:eWVz:", "mistyped-no-cache"),
            // RFC 8941 §4.2: the last value of a repeated key is the value.
            ("no-store, no-store=1", "mistyped-no-store"),
        ] {
            let targeted = format!("max-age=600, {member}");
            assert_eq!(
                bypass(&[
                    (CACHE_CONTROL, "public, max-age=60"),
                    (CDN_CACHE_CONTROL, &targeted),
                ]),
                detail,
                "{member}"
            );
            // The targeted field still governs: a `no-store` on
            // `Cache-Control` would otherwise have been the reason.
            assert_eq!(
                bypass(&[(CACHE_CONTROL, "no-store"), (CDN_CACHE_CONTROL, &targeted)]),
                detail,
                "{member}"
            );
            let d = Directives::parse_targeted(
                &headers(&[(CDN_CACHE_CONTROL, &targeted)]),
                CDN_CACHE_CONTROL,
            )
            .expect("a syntactically valid Dictionary");
            assert!(
                !d.no_store
                    && !d.must_revalidate
                    && !d.proxy_revalidate
                    && !d.private
                    && !d.no_cache,
                "a mistyped value activates nothing: {member}"
            );
        }
    }

    #[test]
    fn well_typed_restrictions_explicit_false_and_extensions_are_not_mistyped() {
        // The distinctions the defensive policy must preserve. Qualified
        // String forms of `private` and `no-cache` are not type errors.
        assert_eq!(
            bypass(&[(CDN_CACHE_CONTROL, "max-age=600, private=\"set-cookie\"")]),
            "private"
        );
        assert!(
            plan(&[(CDN_CACHE_CONTROL, "max-age=600, no-cache=\"set-cookie\"")])
                .requires_validation
        );
        // `?0` is the right type with a false value: bhv-15's last-wins
        // `no-store=?0` stays storable, and so does every other `?0`.
        assert_eq!(
            plan(&[
                (CACHE_CONTROL, "no-store"),
                (CDN_CACHE_CONTROL, "no-store, max-age=600"),
                (CDN_CACHE_CONTROL, "no-store=?0"),
            ])
            .ttl,
            Duration::from_secs(600)
        );
        for member in [
            "must-revalidate=?0",
            "proxy-revalidate=?0",
            "private=?0",
            "no-cache=?0",
        ] {
            plan(&[(CDN_CACHE_CONTROL, &format!("max-age=600, {member}"))]);
        }
        // Unknown and unimplemented extensions restrict nothing this cache
        // knows about, whatever their value types.
        for member in ["x-restrict=1", "no-transform=1", "immutable=\"yes\""] {
            plan(&[(CDN_CACHE_CONTROL, &format!("max-age=600, {member}"))]);
        }
        // A mistyped *permission* is simply not read: it grants nothing to
        // an authenticated request, and costs an anonymous one nothing.
        let authorized = RequestFacts {
            has_authorization: true,
            no_store: false,
        };
        assert_eq!(
            evaluate(
                authorized,
                200,
                &headers(&[(CDN_CACHE_CONTROL, "max-age=600, public=1")])
            ),
            Decision::Bypass("authorization")
        );
        plan(&[(CDN_CACHE_CONTROL, "max-age=600, public=1")]);
        // `Cache-Control` has its own, older error handling, which this
        // policy does not touch: a malformed argument still conservatively
        // forbids stale serving there and is not declined.
        assert!(plan(&[(CACHE_CONTROL, "max-age=60, must-revalidate=bogus")]).must_revalidate);
    }

    #[test]
    fn every_rfc_8941_bare_item_type_can_extend_a_targeted_field() {
        // RFC 9213 permits unknown members and parameters after the complete
        // RFC 8941 Dictionary parses. Exercise all six bare-item types plus
        // an Inner List without consulting their values.
        let p = plan(&[
            ("cache-control", "no-store"),
            (
                "cdn-cache-control",
                "max-age=600;i=1;d=1.5;s=\"value\";t=token;b=:aGk:;f=?0, \
                 inner=(1 \"two\")",
            ),
        ]);
        assert_eq!(p.ttl, Duration::from_secs(600));
    }

    #[test]
    fn newer_types_and_malformed_binary_invalidate_the_rfc_8941_dictionary() {
        for invalid in [
            ":a:",        // one base64 symbol cannot decode
            ":a=aa:",     // base64 padding must be terminal
            ":aGk===:",   // excess padding
            "@0",         // Date is not an RFC 8941 bare-item type
            "%\"hello\"", // nor is Display String
        ] {
            let targeted = format!("max-age=600, extension={invalid}");
            let p = plan(&[
                ("cache-control", "public, max-age=30"),
                ("cdn-cache-control", &targeted),
            ]);
            assert_eq!(
                p.ttl,
                Duration::from_secs(30),
                "{invalid:?} must invalidate the targeted field and trigger fallback"
            );
        }
    }

    #[test]
    #[ignore = "manual hardening-audit scaling probe"]
    fn audit_unknown_targeted_dictionary_member_scaling() {
        for members in [1_000usize, 2_000, 4_000, 8_000] {
            let mut field = String::new();
            for index in 0..members {
                if index != 0 {
                    field.push_str(", ");
                }
                field.push_str(&format!("x{index}=?1"));
            }
            let started = std::time::Instant::now();
            let parsed = parse_dictionary(&field).expect("generated Dictionary parses");
            let elapsed = started.elapsed();
            assert_eq!(parsed.members_seen, members);
            assert!(parsed.cache_directives.is_empty());
            eprintln!(
                "targeted-dictionary members={members} bytes={} elapsed_us={}",
                field.len(),
                elapsed.as_micros()
            );
        }
    }

    #[test]
    fn an_absent_targeted_field_is_not_a_parse_failure() {
        assert!(Directives::parse_targeted(&headers(&[]), CDN_CACHE_CONTROL).is_none());
        assert_eq!(
            governing_directives(&headers(&[("cache-control", "public, max-age=1")])).0,
            Governing::CacheControl
        );
        assert_eq!(
            governing_directives(&headers(&[("cdn-cache-control", "max-age=1")])).0,
            Governing::Targeted
        );
        assert_eq!(
            governing_directives(&headers(&[("cdn-cache-control", "nope,")])).0,
            Governing::CacheControl,
            "an unparseable targeted field is not the governing field"
        );
    }

    #[test]
    fn private_is_never_stored_by_a_shared_cache() {
        assert_eq!(
            bypass(&[("cache-control", "private, max-age=30")]),
            "private"
        );
    }

    #[test]
    fn private_with_a_shared_split_is_stored_for_the_cdn() {
        // delivery-profile §3.2: private for generic shared caches, still
        // cacheable by the operator's own CDN.
        let p = plan(&[
            ("cache-control", "private, max-age=30"),
            ("cdn-cache-control", "max-age=600"),
        ]);
        assert_eq!(p.ttl, Duration::from_secs(600));
    }

    #[test]
    fn no_store_on_the_governing_field_is_absolute() {
        assert_eq!(bypass(&[("cache-control", "no-store")]), "no-store");
    }

    #[test]
    fn no_cache_is_stored_but_marked_validate_before_any_reuse() {
        // RFC 9111 §5.2.2.4: `no-cache` restricts *reuse*, not storage.
        // Keeping the bytes is what lets the next request be a conditional
        // one — the whole point of holding a representation we may not
        // serve unvalidated.
        let p = plan(&[("cache-control", "public, max-age=300, no-cache")]);
        assert!(p.requires_validation);
        assert_eq!(p.ttl, Duration::from_secs(300));
        assert!(
            !p.must_revalidate,
            "no-cache is not must-revalidate: it binds before expiry too"
        );

        // …and without any freshness lifetime it is still stored, because
        // there is no lifetime for it to need.
        let bare = plan(&[("cache-control", "public, no-cache")]);
        assert!(bare.requires_validation);
        assert_eq!(bare.ttl, Duration::ZERO);
    }

    #[test]
    fn no_cache_and_no_store_stay_distinct() {
        assert_eq!(
            bypass(&[("cache-control", "no-store, no-cache")]),
            "no-store",
            "no-store still means nothing is held"
        );
        assert_eq!(
            bypass(&[("cache-control", "private, no-cache, max-age=30")]),
            "private"
        );
        assert!(plan(&[("cdn-cache-control", "max-age=60, no-cache")]).requires_validation);
    }

    #[test]
    fn must_revalidate_and_no_cache_are_carried_separately() {
        let p = plan(&[(
            "cache-control",
            "public, max-age=30, must-revalidate, no-cache",
        )]);
        assert!(p.must_revalidate);
        assert!(p.requires_validation);

        let only_must = plan(&[("cache-control", "public, max-age=30, must-revalidate")]);
        assert!(only_must.must_revalidate);
        assert!(!only_must.requires_validation);
    }

    #[test]
    fn no_explicit_freshness_is_not_stored() {
        assert_eq!(bypass(&[("cache-control", "public")]), "no-freshness");
        assert_eq!(bypass(&[]), "no-freshness");
    }

    #[test]
    fn set_cookie_is_refused() {
        assert_eq!(
            bypass(&[
                ("cache-control", "public, max-age=30"),
                ("set-cookie", "a=b"),
            ]),
            "set-cookie"
        );
    }

    #[test]
    fn vary_is_not_a_freshness_question() {
        // `Vary` decides *which* representation these bytes are, not how
        // long they may be reused. Whether the cache will select on the
        // nominated fields is `vary`'s decision and the store's, so this
        // module says nothing about it in either direction.
        assert_eq!(
            plan(&[
                ("cache-control", "public, max-age=30"),
                ("vary", "accept-language"),
            ])
            .ttl,
            Duration::from_secs(30)
        );
        assert_eq!(
            plan(&[("cache-control", "public, max-age=30"), ("vary", "*")]).ttl,
            Duration::from_secs(30)
        );
    }

    #[test]
    fn non_200_is_not_stored() {
        let h = headers(&[("cache-control", "public, max-age=30")]);
        assert_eq!(
            evaluate(RequestFacts::default(), 404, &h),
            Decision::Bypass("status")
        );
    }

    #[test]
    fn authorization_requires_an_explicit_shared_opt_in() {
        let req = RequestFacts {
            has_authorization: true,
            no_store: false,
        };
        let private = headers(&[("cache-control", "max-age=30")]);
        assert_eq!(
            evaluate(req, 200, &private),
            Decision::Bypass("authorization")
        );

        let opted_in = headers(&[("cache-control", "public, max-age=30")]);
        assert!(matches!(evaluate(req, 200, &opted_in), Decision::Store(_)));

        let proxy_revalidate = headers(&[("cache-control", "max-age=30, proxy-revalidate")]);
        assert_eq!(
            evaluate(req, 200, &proxy_revalidate),
            Decision::Bypass("authorization"),
            "proxy-revalidate constrains stale reuse; it is not RFC 9111 §3.5 permission"
        );

        for permitted in ["max-age=30, must-revalidate", "max-age=30, s-maxage=20"] {
            assert!(
                matches!(
                    evaluate(req, 200, &headers(&[("cache-control", permitted)])),
                    Decision::Store(_)
                ),
                "{permitted} is an explicit RFC 9111 §3.5 permission"
            );
        }
    }

    #[test]
    fn request_no_store_wins_over_everything() {
        let req = RequestFacts {
            has_authorization: false,
            no_store: true,
        };
        let h = headers(&[("cache-control", "public, max-age=30")]);
        assert_eq!(evaluate(req, 200, &h), Decision::Bypass("request-no-store"));
    }

    #[test]
    fn sdk_targeted_must_revalidate_preserves_the_authenticated_reuse_rule() {
        let req = RequestFacts {
            has_authorization: true,
            no_store: false,
        };
        let policy = radis_core::CachePolicy::private()
            .browser_ttl(Duration::from_secs(1))
            .shared_ttl(Duration::from_secs(2));
        let baseline = radis_http::cache_control_value(&policy).unwrap();
        let targeted = radis_http::cdn_cache_control_value(&policy).unwrap();
        assert_eq!(
            evaluate(
                req,
                200,
                &headers(&[
                    ("cache-control", &baseline),
                    ("cdn-cache-control", &targeted)
                ])
            ),
            Decision::Bypass("authorization")
        );
        let policy = policy
            .must_revalidate()
            .stale_if_error(Duration::from_secs(60));
        let baseline = radis_http::cache_control_value(&policy).unwrap();
        let targeted = radis_http::cdn_cache_control_value(&policy).unwrap();
        let Decision::Store(plan) = evaluate(
            req,
            200,
            &headers(&[
                ("cache-control", &baseline),
                ("cdn-cache-control", &targeted),
            ]),
        ) else {
            panic!("RFC 9111 permits authenticated reuse with targeted must-revalidate");
        };
        assert!(plan.must_revalidate);
    }

    #[test]
    fn must_revalidate_is_carried_into_the_plan() {
        assert!(plan(&[("cache-control", "public, max-age=30, must-revalidate")]).must_revalidate);
        assert!(plan(&[("cache-control", "public, max-age=30, proxy-revalidate")]).must_revalidate);
        assert!(
            plan(&[(
                "cache-control",
                "public, s-maxage=30, stale-while-revalidate=60, stale-if-error=60",
            )])
            .must_revalidate,
            "s-maxage implies proxy-revalidate for a shared cache"
        );
    }

    #[test]
    fn directive_parsing_tolerates_case_whitespace_and_quotes() {
        let d = Directives::parse(
            &headers(&[(
                "cache-control",
                "  PUBLIC ,  Max-Age = \"42\" , no-transform ",
            )]),
            CACHE_CONTROL,
        );
        assert!(d.public);
        assert_eq!(d.max_age, Some(42));
    }

    #[test]
    fn commas_inside_quoted_arguments_do_not_split_directives() {
        let d = Directives::parse(
            &headers(&[("cache-control", "private=\"a,b\", max-age=10")]),
            CACHE_CONTROL,
        );
        assert!(d.private);
        assert_eq!(d.max_age, Some(10));
    }

    #[test]
    fn repeated_header_lines_are_combined() {
        let d = Directives::parse(
            &headers(&[("cache-control", "public"), ("cache-control", "max-age=5")]),
            CACHE_CONTROL,
        );
        assert!(d.public);
        assert_eq!(d.max_age, Some(5));
    }

    #[test]
    fn repeated_targeted_field_lines_are_combined_before_the_dictionary_parse() {
        // RFC 9110 §5.3: two `CDN-Cache-Control` lines are one field value,
        // `"max-age=1, max-age=600"`, parsed once as a Dictionary. Both
        // lines are the same key, so RFC 8941 §4.2's last-wins rule for a
        // duplicate key decides: 600, not 1, and not "the first line only".
        let d = Directives::parse_targeted(
            &headers(&[
                ("cdn-cache-control", "max-age=1"),
                ("cdn-cache-control", "max-age=600"),
            ]),
            CDN_CACHE_CONTROL,
        )
        .expect("two valid lines combine into one valid Dictionary");
        assert_eq!(d.max_age, Some(600));

        // And the same fact through the whole decision, with `Cache-Control`
        // saying `no-store` so a consumer that dropped the targeted field
        // would bypass rather than quietly disagree about the TTL.
        assert_eq!(
            plan(&[
                ("cache-control", "no-store"),
                ("cdn-cache-control", "max-age=1"),
                ("cdn-cache-control", "max-age=600"),
            ])
            .ttl,
            Duration::from_secs(600)
        );
    }

    #[test]
    fn a_duplicate_dictionary_key_keeps_the_last_value() {
        // Within one line, too: RFC 8941 §4.2 has no "first wins" mode.
        let d = Directives::parse_targeted(
            &headers(&[("cdn-cache-control", "max-age=1, max-age=600")]),
            CDN_CACHE_CONTROL,
        )
        .expect("a duplicate key is not a syntax error");
        assert_eq!(d.max_age, Some(600));

        // The boolean form is the sharpest case, because it flips the
        // storage decision rather than a number: `no-store` (bare, so `?1`)
        // followed by `no-store=?0` means the response IS storable.
        let p = plan(&[
            ("cache-control", "no-store"),
            ("cdn-cache-control", "no-store, max-age=600"),
            ("cdn-cache-control", "no-store=?0"),
        ]);
        assert_eq!(p.ttl, Duration::from_secs(600));
    }

    #[test]
    fn field_lines_are_parsed_as_one_value_not_independently() {
        // Each line parses on its own, but the combined value
        // `"max-age=600,, no-store"` has an empty member and is not a
        // Dictionary. A consumer that parsed line-by-line and merged would
        // accept input the combined grammar rejects; the correct outcome is
        // an invalid targeted field, so `Cache-Control` governs (§3.2.1
        // rule 2) and this response is not stored.
        assert!(
            Directives::parse_targeted(
                &headers(&[
                    ("cdn-cache-control", "max-age=600,"),
                    ("cdn-cache-control", "no-store"),
                ]),
                CDN_CACHE_CONTROL,
            )
            .is_none()
        );
        assert_eq!(
            bypass(&[
                ("cache-control", "no-store"),
                ("cdn-cache-control", "max-age=600,"),
                ("cdn-cache-control", "no-store"),
            ]),
            "no-store"
        );
    }

    #[test]
    fn a_zero_ttl_still_stores_so_stale_windows_remain_usable() {
        let p = plan(&[("cache-control", "public, max-age=0, stale-if-error=60")]);
        assert_eq!(p.ttl, Duration::ZERO);
        assert_eq!(p.sie, Some(Duration::from_secs(60)));
    }
}
