#![allow(clippy::unwrap_used)]

use proptest::prelude::*;

use super::*;

const OK: &[u8] = b"HTTP/1.1 200 Connection Established\r\n\r\n";

#[test]
fn request_encodes_ipv4_ipv6_and_domains() {
    for (target, authority) in [
        (
            TargetAddr::Ip([192, 0, 2, 1].into(), 6881),
            "192.0.2.1:6881",
        ),
        (
            TargetAddr::from("[2001:db8::42]:443".parse::<SocketAddr>().unwrap()),
            "[2001:db8::42]:443",
        ),
        (
            TargetAddr::domain("example.test", 80).unwrap(),
            "example.test:80",
        ),
    ] {
        let request = encode_request(&target, None, None).unwrap();
        assert_eq!(
            request,
            format!("CONNECT {authority} HTTP/1.1\r\nHost: {authority}\r\n\r\n").as_bytes()
        );
    }
}

#[test]
fn request_encodes_basic_auth_and_user_agent() {
    let target = TargetAddr::domain("example.test", 443).unwrap();
    for (username, password, expected) in [
        ("", "", "Og=="),
        ("a", "", "YTo="),
        ("a", "b", "YTpi"),
        ("user", "secret", "dXNlcjpzZWNyZXQ="), // gitleaks:allow (test vector)
        ("u", "p:x", "dTpwOng="),
    ] {
        let auth = Credentials::new(username, password).unwrap();
        assert_eq!(format!("{auth:?}"), "Credentials([redacted])");
        assert_eq!(format!("{auth:#?}"), "Credentials([redacted])");
        let request = encode_request(&target, Some(&auth), Some("nertorrent/test")).unwrap();
        assert!(
            request
                == format!(
                    "CONNECT example.test:443 HTTP/1.1\r\nHost: example.test:443\r\n\
                     Proxy-Authorization: Basic {expected}\r\nUser-Agent: nertorrent/test\r\n\r\n"
                )
                .as_bytes()
        );
    }
    assert!(Credentials::new([0xff, 0xff], "").unwrap().encoded == "//86");
}

#[test]
fn request_rejects_injection_and_invalid_authority_separators() {
    let valid = TargetAddr::domain("example.test", 80).unwrap();
    for invalid in ["a\rb", "a\nb", "a\0b"] {
        let target = TargetAddr::domain(invalid, 80).unwrap();
        assert_eq!(
            encode_request(&target, None, None),
            Err(CodecError::InvalidHost)
        );
        assert_eq!(
            Credentials::new(invalid, "pass").unwrap_err(),
            CodecError::InvalidUsername
        );
        assert_eq!(
            Credentials::new("user", invalid).unwrap_err(),
            CodecError::InvalidPassword
        );
        assert_eq!(
            encode_request(&valid, None, Some(invalid)),
            Err(CodecError::InvalidUserAgent)
        );
    }
    for invalid in [
        "a b", "a\tb", "a:b", "a@b", "a/b", "a#b", "a?b", "[::1]", "é.test",
    ] {
        let target = TargetAddr::domain(invalid, 80).unwrap();
        assert_eq!(
            encode_request(&target, None, None),
            Err(CodecError::InvalidHost)
        );
    }
    assert_eq!(
        Credentials::new("user:name", "pass").unwrap_err(),
        CodecError::InvalidUsername
    );
}

#[test]
fn response_parses_byte_by_byte_with_crlf_or_lf() {
    for response in [
        b"HTTP/1.1 204 No Content\r\nProxy-Agent: proxy\r\n\r\n".as_slice(),
        b"HTTP/1.0 204 No Content\nProxy-Agent: proxy\n\n",
        b"HTTP/1.0 204\nProxy-Agent: proxy\r\n\n",
    ] {
        let mut parser = ReplyParser::new();
        assert_eq!(parser.feed(b""), (0, ParseStatus::NeedMore));
        for (index, byte) in response.iter().enumerate() {
            let status = if index + 1 == response.len() {
                ParseStatus::Done(204)
            } else {
                ParseStatus::NeedMore
            };
            assert_eq!(parser.feed(std::slice::from_ref(byte)), (1, status));
        }
        assert_eq!(parser.feed(b"tunnel"), (0, ParseStatus::Done(204)));
        assert_eq!(parser.finish(), Ok(204));
    }
}

#[test]
fn response_leaves_tunnel_bytes_at_every_split() {
    let payload = b"\x00peer data\r\n\r\n";
    let response = [OK, payload].concat();
    for split in 0..OK.len() {
        let mut parser = ReplyParser::new();
        assert_eq!(
            parser.feed(&response[..split]),
            (split, ParseStatus::NeedMore)
        );
        let (consumed, status) = parser.feed(&response[split..]);
        assert_eq!(status, ParseStatus::Done(200));
        assert_eq!(consumed + split, OK.len());
        assert_eq!(&response[split + consumed..], payload);
    }
}

#[test]
fn response_header_byte_limit_includes_status_and_terminator() {
    for size in [MAX_HEADER_BYTES, MAX_HEADER_BYTES + 1] {
        let mut response = b"HTTP/1.1 200 OK\r\nX: ".to_vec();
        response.resize(size - 4, b'a');
        response.extend_from_slice(b"\r\n\r\ntunnel");
        let mut parser = ReplyParser::new();
        let expected = if size == MAX_HEADER_BYTES {
            ParseStatus::Done(200)
        } else {
            ParseStatus::Error(&CodecError::HeadersTooLarge)
        };
        assert_eq!(parser.feed(&response), (MAX_HEADER_BYTES, expected));
    }
    let no_terminator = vec![b'a'; MAX_HEADER_BYTES * 2];
    let mut parser = ReplyParser::new();
    assert_eq!(
        parser.feed(&no_terminator),
        (
            MAX_HEADER_BYTES,
            ParseStatus::Error(&CodecError::HeadersTooLarge)
        )
    );
}

#[test]
fn response_header_count_limit_counts_repeated_fields() {
    let mut response = b"HTTP/1.1 200 OK\r\n".to_vec();
    response.extend_from_slice(&b"X: y\r\n".repeat(MAX_HEADERS));
    let header_bytes = response.len();
    let mut parser = ReplyParser::new();
    assert_eq!(
        parser.feed(&response),
        (header_bytes, ParseStatus::NeedMore)
    );
    assert_eq!(parser.feed(b"\r\n"), (2, ParseStatus::Done(200)));

    let mut parser = ReplyParser::new();
    assert_eq!(
        parser.feed(&response),
        (header_bytes, ParseStatus::NeedMore)
    );
    assert_eq!(
        parser.feed(b"X: z\r\n\r\n"),
        (6, ParseStatus::Error(&CodecError::TooManyHeaders))
    );
}

#[test]
fn non_success_status_is_typed() {
    for code in [101, 199, 300, 403, 502, 599] {
        let response = format!("HTTP/1.1 {code} Reason\r\n\r\n");
        let mut parser = ReplyParser::new();
        let expected = CodecError::Reply(ReplyError::Status(code));
        assert_eq!(
            parser.feed(response.as_bytes()),
            (response.len(), ParseStatus::Error(&expected))
        );
        assert_eq!(parser.feed(b"body"), (0, ParseStatus::Error(&expected)));
        assert_eq!(parser.finish(), Err(expected));
    }
}

#[test]
fn proxy_auth_required_exposes_the_first_challenge() {
    for (headers, challenge) in [
        (
            "Proxy-AuThEnTiCaTe:\t Basic realm=\"proxy\" \t\r\nProxy-Authenticate: Other\r\n",
            Some(b"Basic realm=\"proxy\"".as_slice()),
        ),
        ("Other: Basic\r\n", None),
    ] {
        let response = format!("HTTP/1.1 407 Proxy Authentication Required\r\n{headers}\r\n");
        let mut parser = ReplyParser::new();
        let expected = CodecError::Reply(ReplyError::ProxyAuthRequired {
            proxy_authenticate: challenge.map(Into::into),
        });
        let input = [response.as_bytes(), b"body"].concat();
        assert_eq!(
            parser.feed(&input),
            (response.len(), ParseStatus::Error(&expected))
        );
        assert_eq!(parser.finish(), Err(expected));
    }
}

#[test]
fn response_rejects_malformed_lines() {
    for line in [
        "HTTP/2 200 OK",
        "HTTP/1.1 20 OK",
        "HTTP/1.1 2000 OK",
        "HTTP/1.1 2x0 OK",
        "HTTP/1.1 200OK",
        "HTTP/1.1 200 O\0K",
    ] {
        let mut parser = ReplyParser::new();
        let input = format!("{line}\r\n\r\n");
        assert_eq!(
            parser.feed(input.as_bytes()),
            (
                line.len() + 2,
                ParseStatus::Error(&CodecError::InvalidStatusLine)
            )
        );
    }
    for field in [
        "No separator",
        "Folded : x",
        " folded",
        "X: a\rb",
        ": x",
        "X: a\0b",
    ] {
        let mut parser = ReplyParser::new();
        let prefix = b"HTTP/1.1 200 OK\n";
        let input = [prefix, field.as_bytes(), b"\r\n\r\n"].concat();
        assert_eq!(
            parser.feed(&input),
            (
                prefix.len() + field.len() + 2,
                ParseStatus::Error(&CodecError::InvalidHeader)
            )
        );
    }
    for end in 0..OK.len() {
        let mut parser = ReplyParser::new();
        assert_eq!(parser.feed(&OK[..end]), (end, ParseStatus::NeedMore));
        assert_eq!(parser.finish(), Err(CodecError::Truncated));
    }
}

proptest! {
    #[test]
    fn arbitrary_response_bytes_are_panic_free_and_chunk_invariant(
        data in proptest::collection::vec(any::<u8>(), 0..(MAX_HEADER_BYTES * 2)),
        prefix in prop::sample::select(vec![
            b"".as_slice(),
            b"HTTP/1.1 200 OK\r\nX: ",
            b"HTTP/1.0 407\nProxy-Authenticate: ",
            OK,
        ]),
        chunk_size in 1..256usize,
    ) {
        let input = [prefix, &data].concat();
        let mut whole = ReplyParser::new();
        let (expected_consumed, _) = whole.feed(&input);
        let mut chunked = ReplyParser::new();
        let mut consumed = 0;
        for chunk in input.chunks(chunk_size) {
            let (count, status) = chunked.feed(chunk);
            consumed += count;
            if status != ParseStatus::NeedMore {
                break;
            }
            prop_assert_eq!(count, chunk.len());
        }
        prop_assert_eq!(consumed, expected_consumed);
        prop_assert!(consumed <= MAX_HEADER_BYTES);
        prop_assert_eq!(chunked.finish(), whole.finish());
    }
}
