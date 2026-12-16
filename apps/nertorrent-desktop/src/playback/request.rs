//! Pure validation for the local playback HTTP endpoint.

use hyper::header::{HOST, IF_RANGE, ORIGIN, RANGE};
use hyper::{HeaderMap, Method, StatusCode, Uri};

pub(super) const TOKEN_LEN: usize = 43;

#[derive(Debug, PartialEq, Eq)]
pub(super) struct Route<'a> {
    pub token: &'a str,
    pub extension: &'a str,
    pub head: bool,
}

pub(super) fn route<'a>(
    loopback: bool,
    host: &str,
    method: &Method,
    uri: &'a Uri,
    headers: &HeaderMap,
) -> Result<Route<'a>, StatusCode> {
    let bad_request = StatusCode::BAD_REQUEST;
    let forbidden = StatusCode::FORBIDDEN;
    let not_found = StatusCode::NOT_FOUND;
    if !loopback {
        return Err(forbidden);
    }
    let mut hosts = headers.get_all(HOST).iter();
    let supplied_host = hosts.next().ok_or(bad_request)?;
    if hosts.next().is_some() {
        return Err(bad_request);
    }
    if supplied_host.as_bytes() != host.as_bytes() {
        return Err(forbidden);
    }
    if uri
        .authority()
        .is_some_and(|authority| authority.as_str() != host)
        || uri.scheme_str().is_some_and(|scheme| scheme != "http")
    {
        return Err(forbidden);
    }
    if !matches!(*method, Method::GET | Method::HEAD) {
        return Err(StatusCode::METHOD_NOT_ALLOWED);
    }
    let origin_matches = |origin: &hyper::header::HeaderValue| {
        origin.as_bytes().strip_prefix(b"http://") == Some(host.as_bytes())
    };
    let mut origins = headers.get_all(ORIGIN).iter();
    let mut sites = headers.get_all("sec-fetch-site").iter();
    if origins.next().is_some_and(|origin| !origin_matches(origin))
        || origins.next().is_some()
        || sites
            .next()
            .is_some_and(|site| !matches!(site.as_bytes(), b"same-origin" | b"none"))
        || sites.next().is_some()
    {
        return Err(forbidden);
    }
    if uri.query().is_some() {
        return Err(not_found);
    }
    let (token, filename) = uri
        .path()
        .strip_prefix("/stream/")
        .and_then(|path| path.split_once('/'))
        .ok_or(not_found)?;
    let extension = filename.strip_prefix("media.").ok_or(not_found)?;
    if token.len() != TOKEN_LEN
        || !token
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
        || !(2..=4).contains(&extension.len())
        || !extension
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit())
    {
        return Err(not_found);
    }
    Ok(Route {
        token,
        extension,
        head: *method == Method::HEAD,
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Range {
    Full,
    Partial { offset: u64, len: u64 },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum RangeError {
    Malformed,
    Unsatisfiable,
}

pub(super) fn range(headers: &HeaderMap, total: u64) -> Result<Range, RangeError> {
    let mut values = headers.get_all(RANGE).iter();
    let Some(value) = values.next() else {
        return Ok(Range::Full);
    };
    if values.next().is_some() {
        return Err(RangeError::Malformed);
    }
    // There are no validators, so every If-Range condition falls back to the full file.
    if headers.contains_key(IF_RANGE) {
        return Ok(Range::Full);
    }
    resolve_range(value.as_bytes(), total)
}

pub(super) fn resolve_range(value: &[u8], total: u64) -> Result<Range, RangeError> {
    use RangeError::{Malformed, Unsatisfiable};
    let (unit, spec) = split(value, b'=').ok_or(Malformed)?;
    if unit.is_empty()
        || !unit
            .iter()
            .all(|&byte| byte.is_ascii_alphanumeric() || b"!#$%&'*+-.^`_|~".contains(&byte))
    {
        return Err(Malformed);
    }
    if !unit.eq_ignore_ascii_case(b"bytes") {
        return Ok(Range::Full);
    }
    let (start, end) = split(spec, b'-').ok_or(Malformed)?;
    let (offset, len) = if start.is_empty() {
        let suffix = decimal(end)?.min(total);
        if suffix == 0 {
            return Err(Unsatisfiable);
        }
        (total - suffix, suffix)
    } else {
        let start = decimal(start)?;
        let end = if end.is_empty() {
            None
        } else {
            let end = decimal(end)?;
            if end < start {
                return Err(Malformed);
            }
            Some(end)
        };
        let available = total
            .checked_sub(start)
            .filter(|&len| len > 0)
            .ok_or(Unsatisfiable)?;
        let len = match end {
            Some(end) => (end - start).min(available - 1) + 1,
            None => available,
        };
        (start, len)
    };
    Ok(Range::Partial { offset, len })
}

fn split(input: &[u8], delimiter: u8) -> Option<(&[u8], &[u8])> {
    let offset = input.iter().position(|&byte| byte == delimiter)?;
    Some((&input[..offset], &input[offset + 1..]))
}

fn decimal(bytes: &[u8]) -> Result<u64, RangeError> {
    if bytes.is_empty() || !bytes.iter().all(u8::is_ascii_digit) {
        return Err(RangeError::Malformed);
    }
    bytes.iter().try_fold(0_u64, |value, &byte| {
        value
            .checked_mul(10)
            .and_then(|value| value.checked_add(u64::from(byte - b'0')))
            .ok_or(RangeError::Malformed)
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[test]
    fn single_ranges_resolve_to_file_relative_intervals() {
        for (request, offset, len) in [
            ("bytes=100-199", 100, 100),
            ("bytes=900-", 900, 100),
            ("bytes=-128", 872, 128),
            ("bytes=900-5000", 900, 100),
            ("Bytes=-9999", 0, 1000),
        ] {
            assert_eq!(
                resolve_range(request.as_bytes(), 1000),
                Ok(Range::Partial { offset, len })
            );
        }
        for request in ["bytes=1000-", "bytes=-0"] {
            assert_eq!(
                resolve_range(request.as_bytes(), 1000),
                Err(RangeError::Unsatisfiable)
            );
        }
        for request in [
            "bytes=5-3",
            "bytes=1-2,3-4",
            "bytes=+1-2",
            "bytes=-",
            "bytes=1-2-3",
        ] {
            assert_eq!(
                resolve_range(request.as_bytes(), 1000),
                Err(RangeError::Malformed)
            );
        }
        assert_eq!(resolve_range(b"items=1-2", 1000), Ok(Range::Full));
        assert_eq!(
            resolve_range(b"bytes=0-18446744073709551615", u64::MAX),
            Ok(Range::Partial {
                offset: 0,
                len: u64::MAX
            })
        );
        assert_eq!(
            resolve_range(b"bytes=18446744073709551616-", u64::MAX),
            Err(RangeError::Malformed)
        );
    }

    proptest! {
        #[test]
        fn invalid_and_overflowing_ranges_never_escape_file(
            raw in proptest::collection::vec(any::<u8>(), 0..96),
            start in any::<u64>(),
            end in any::<u64>(),
            total in prop_oneof![Just(0_u64), Just(u64::MAX), any::<u64>()],
        ) {
            let closed = format!("bytes={start}-{end}");
            let open = format!("bytes={start}-");
            let suffix = format!("bytes=-{end}");
            for input in [raw.as_slice(), closed.as_bytes(), open.as_bytes(), suffix.as_bytes()] {
                if let Ok(Range::Partial { offset, len }) = resolve_range(input, total) {
                    prop_assert!(len > 0);
                    prop_assert!(offset.checked_add(len).is_some_and(|end| end <= total));
                }
            }
        }
    }
}
