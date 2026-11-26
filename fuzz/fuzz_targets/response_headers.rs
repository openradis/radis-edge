#![no_main]

use http::{HeaderMap, HeaderName, HeaderValue};
use libfuzzer_sys::fuzz_target;

fn append(headers: &mut HeaderMap, name: HeaderName, bytes: &[u8]) {
    if let Ok(value) = HeaderValue::from_bytes(bytes) {
        headers.append(name, value);
    }
}

fuzz_target!(|data: &[u8]| {
    // Exercise both a single field line and the RFC 9110 repeated-line
    // combination path. Bytes rejected by HeaderValue never reach these
    // parsers in the real process either.
    let split = data.len() / 2;
    let mut targeted = HeaderMap::new();
    append(
        &mut targeted,
        HeaderName::from_static("cdn-cache-control"),
        &data[..split],
    );
    append(
        &mut targeted,
        HeaderName::from_static("cdn-cache-control"),
        &data[split..],
    );
    let _ = radis_edge::policy::Directives::parse_targeted(
        &targeted,
        radis_edge::policy::CDN_CACHE_CONTROL,
    );
    let _ = radis_edge::policy::governing_directives(&targeted);

    let mut ordinary = HeaderMap::new();
    append(
        &mut ordinary,
        HeaderName::from_static("cache-control"),
        data,
    );
    let _ = radis_edge::policy::Directives::parse(&ordinary, "cache-control");

    let mut age = HeaderMap::new();
    append(&mut age, HeaderName::from_static("age"), data);
    let _ = radis_edge::headers::prepare_for_storage(&age, false);

    let mut vary = HeaderMap::new();
    append(&mut vary, HeaderName::from_static("vary"), &data[..split]);
    append(&mut vary, HeaderName::from_static("vary"), &data[split..]);
    let _ = radis_edge::vary::evaluate(&vary);

    let mut groups = HeaderMap::new();
    append(
        &mut groups,
        HeaderName::from_static("cache-groups"),
        &data[..split],
    );
    append(
        &mut groups,
        HeaderName::from_static("cache-groups"),
        &data[split..],
    );
    let _ = radis_edge::headers::read_cache_groups(&groups);

    let mut invalidation = HeaderMap::new();
    append(
        &mut invalidation,
        HeaderName::from_static("cache-group-invalidation"),
        &data[..split],
    );
    append(
        &mut invalidation,
        HeaderName::from_static("cache-group-invalidation"),
        &data[split..],
    );
    let _ = radis_edge::headers::read_cache_group_invalidation(&invalidation);
});
