use super::*;

#[test]
fn parses_only_satisfied_byte_ranges_with_known_totals() {
    for (raw, expected) in [
        (
            b"bytes 0-0/1".as_slice(),
            ContentRange {
                start: 0,
                end: 0,
                total: 1,
            },
        ),
        (
            b"\tByTeS 10-12/20 ",
            ContentRange {
                start: 10,
                end: 12,
                total: 20,
            },
        ),
        (
            b"bytes 18446744073709551613-18446744073709551614/18446744073709551615",
            ContentRange {
                start: u64::MAX - 2,
                end: u64::MAX - 1,
                total: u64::MAX,
            },
        ),
    ] {
        assert_eq!(parse_content_range(raw), Ok(expected));
    }
    for raw in [
        b"".as_slice(),
        b"bytes */9",
        b"bytes 1-8/*",
        b"items 1-2/3",
        b"bytes 3-2/4",
        b"bytes 1-4/4",
        b"bytes 0-0/0",
        b"bytes +1-2/3",
        b"bytes 1 -2/3",
        b"bytes  1-2/3",
        b"bytes 1-2/3, bytes 1-2/3",
        b"bytes 1-2/18446744073709551616",
        b"bytes 1-2/\xff",
        b"bytes 1-2/3\r\n",
    ] {
        assert_eq!(
            parse_content_range(raw),
            Err(ResponseError::InvalidContentRange),
            "{raw:?}"
        );
    }
}

fn head(
    status: u16,
    content_range: Option<&[u8]>,
    content_length: Option<u64>,
) -> ResponseHead<'_> {
    ResponseHead {
        status,
        content_range,
        content_length,
        content_encoding: None,
    }
}

#[test]
fn validates_status_range_length_and_encoding_before_reading() {
    let partial = FileRange::new(2, 3, 8).unwrap();
    let whole = FileRange::new(0, 8, 8).unwrap();
    let range = Some(b"bytes 2-4/8".as_slice());
    use ResponseError::*;
    for (request, response, cap, expected) in [
        (partial, head(206, range, Some(3)), 3, Ok(())),
        (whole, head(200, None, None), 8, Ok(())),
        (whole, head(206, Some(b"bytes 0-7/8"), Some(8)), 8, Ok(())),
        (
            partial,
            head(200, None, Some(8)),
            8,
            Err(UnexpectedFullResponse),
        ),
        (
            whole,
            head(200, range, Some(8)),
            8,
            Err(InvalidContentRange),
        ),
        (
            partial,
            head(206, None, Some(3)),
            8,
            Err(InvalidContentRange),
        ),
        (
            partial,
            head(206, Some(b"bytes 1-4/8"), None),
            8,
            Err(RangeMismatch),
        ),
        (
            partial,
            head(206, Some(b"bytes 2-3/8"), None),
            8,
            Err(RangeMismatch),
        ),
        (
            partial,
            head(206, Some(b"bytes 2-4/9"), None),
            8,
            Err(RangeMismatch),
        ),
        (
            partial,
            head(206, range, Some(2)),
            8,
            Err(WrongLength {
                expected: 3,
                actual: 2,
            }),
        ),
        (
            partial,
            head(206, range, Some(4)),
            8,
            Err(WrongLength {
                expected: 3,
                actual: 4,
            }),
        ),
        (partial, head(206, range, Some(9)), 8, Err(BodyTooLarge)),
        (partial, head(206, range, None), 2, Err(BodyTooLarge)),
        (partial, head(404, None, None), 8, Err(Status(404))),
        (partial, head(503, None, None), 8, Err(Status(503))),
    ] {
        assert_eq!(validate_head(request, response, cap).map(|_| ()), expected);
    }

    let mut response = head(206, range, None);
    response.content_encoding = Some(b"gzip");
    assert_eq!(
        validate_head(partial, response, 8).unwrap_err(),
        ContentEncoding
    );
    response.content_encoding = Some(b"\tIDentIty ");
    assert!(validate_head(partial, response, 8).is_ok());
}

#[test]
fn validates_actual_body_length_incrementally() {
    use ResponseError::*;
    let request = FileRange::new(2, 3, 8).unwrap();
    let response = head(206, Some(b"bytes 2-4/8"), None);
    let mut body = validate_head(request, response, 4).unwrap();
    assert_eq!(body.push(1), Ok(()));
    assert_eq!(body.push(2), Ok(()));
    assert_eq!(body.finish(), Ok(()));

    let mut body = validate_head(request, response, 4).unwrap();
    body.push(2).unwrap();
    assert_eq!(
        body.finish(),
        Err(WrongLength {
            expected: 3,
            actual: 2
        })
    );
    assert_eq!(
        validate_head(request, response, 4).unwrap().push(4),
        Err(WrongLength {
            expected: 3,
            actual: 4
        })
    );

    let mut body = validate_head(request, response, 4).unwrap();
    body.push(3).unwrap();
    assert_eq!(body.push(2), Err(BodyTooLarge));
    assert_eq!(body.push(u64::MAX), Err(BodyTooLarge));
}

#[test]
fn resolves_safe_http_redirects_up_to_the_limit() {
    use ResponseError::*;
    let base = Url::parse("https://seed.test/sub/file?old=1").unwrap();
    for (location, expected) in [
        (
            b"../new?token=a%2Fb#x".as_slice(),
            "https://seed.test/new?token=a%2Fb",
        ),
        (b" /elsewhere ", "https://seed.test/elsewhere"),
        (b"?next=1", "https://seed.test/sub/file?next=1"),
        (b"//other.test/new", "https://other.test/new"),
        (b"http://other.test/file", "http://other.test/file"),
    ] {
        assert_eq!(
            resolve_redirect(&base, location, 4, 5).unwrap().as_str(),
            expected
        );
    }
    for raw in [
        b"".as_slice(),
        b"\xff",
        b"file:///x",
        b"http://user:pass@seed.test/",
        b"bad path",
        b"bad\tpath",
        b"new\r\n",
        b"\\other",
    ] {
        assert_eq!(resolve_redirect(&base, raw, 0, 5), Err(InvalidLocation));
    }
    assert_eq!(
        resolve_redirect(&base, b"/next", 5, 5),
        Err(TooManyRedirects)
    );
    assert_eq!(
        resolve_redirect(&base, b"/next", 0, 0),
        Err(TooManyRedirects)
    );
    for status in [301, 302, 303, 307, 308] {
        assert!(is_redirect(status));
    }
    for status in [200, 206, 300, 304, 404] {
        assert!(!is_redirect(status));
    }
}

#[test]
fn classifies_http_errors_for_backoff() {
    for status in [500, 503, 599] {
        assert!(ResponseError::Status(status).is_retryable());
    }
    for error in [
        ResponseError::Status(403),
        ResponseError::Status(404),
        ResponseError::Status(408),
        ResponseError::Status(416),
        ResponseError::Status(429),
        ResponseError::BodyTooLarge,
        ResponseError::RangeMismatch,
        ResponseError::TooManyRedirects,
    ] {
        assert!(!error.is_retryable());
    }
}
