#![allow(clippy::unwrap_used)]

use proptest::prelude::*;

use super::*;

#[test]
fn greetings_and_method_selection() {
    for (method, code) in [(AuthMethod::NoAuth, 0), (AuthMethod::UsernamePassword, 2)] {
        assert_eq!(method.greeting(), [5, 1, code]);
        assert_eq!(method.check_selection([5, code]), Ok(()));
        assert_eq!(
            method.check_selection([4, code]),
            Err(CodecError::InvalidVersion {
                expected: 5,
                actual: 4,
            })
        );
        assert_eq!(
            method.check_selection([5, 0xff]),
            Err(CodecError::NoAcceptableMethods)
        );
        for unoffered in [code ^ 2, 1, 0x80] {
            assert_eq!(
                method.check_selection([5, unoffered]),
                Err(CodecError::UnexpectedMethod(unoffered))
            );
        }
    }
}

#[test]
fn username_password_request_and_reply() {
    let auth = Credentials::new("alfa", b"bravo").unwrap();
    assert!(auth.auth_request() == b"\x01\x04alfa\x05bravo");
    assert_eq!(format!("{auth:?}"), "Credentials([redacted])");
    assert_eq!(format!("{auth:#?}"), "Credentials([redacted])");
    assert_eq!(check_auth_reply([1, 0]), Ok(()));
    assert_eq!(
        check_auth_reply([5, 0]),
        Err(CodecError::InvalidVersion {
            expected: 1,
            actual: 5,
        })
    );
    for status in 1..=255 {
        assert_eq!(
            check_auth_reply([1, status]),
            Err(CodecError::AuthRejected(status))
        );
    }
}

#[test]
fn credential_length_is_checked_in_bytes() {
    let max = [0xab; 255];
    let auth = Credentials::new(max, max).unwrap();
    assert_eq!(auth.auth_request().len(), 513);
    assert_eq!(auth.auth_request()[1], 255);
    assert_eq!(auth.auth_request()[257], 255);
    for invalid in ["", &"é".repeat(128)] {
        assert_eq!(
            Credentials::new(invalid, "password").unwrap_err(),
            CodecError::InvalidUsernameLength
        );
        assert_eq!(
            Credentials::new("username", invalid).unwrap_err(),
            CodecError::InvalidPasswordLength
        );
    }
}

fn address_cases() -> [(TargetAddr, &'static [u8]); 3] {
    [
        (
            TargetAddr::from("192.0.2.1:6881".parse::<SocketAddr>().unwrap()),
            b"\x01\xc0\x00\x02\x01\x1a\xe1",
        ),
        (
            TargetAddr::from("[2001:db8::1]:443".parse::<SocketAddr>().unwrap()),
            b"\x04\x20\x01\x0d\xb8\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x01\x01\xbb",
        ),
        (
            TargetAddr::domain("example.test", 80).unwrap(),
            b"\x03\x0cexample.test\x00\x50",
        ),
    ]
}

#[test]
fn both_commands_encode_all_address_types() {
    for (target, address) in address_cases() {
        for (command, code) in [(Command::Connect, 1), (Command::UdpAssociate, 3)] {
            let request = encode_request(command, &target);
            assert_eq!(request, [&[5, code, 0], address].concat());
        }
    }
}

#[test]
fn reply_addresses_parse_byte_by_byte() {
    for (target, address) in address_cases() {
        let reply = [b"\x05\x00\x00".as_slice(), address].concat();
        let mut parser = ReplyParser::new();
        assert_eq!(parser.feed(&mut &[][..]), ParseStatus::NeedMore);
        for (index, byte) in reply.iter().enumerate() {
            let mut chunk = std::slice::from_ref(byte);
            let status = if index + 1 == reply.len() {
                ParseStatus::Done(&target)
            } else {
                ParseStatus::NeedMore
            };
            assert_eq!(parser.feed(&mut chunk), status);
            assert!(chunk.is_empty());
        }
        let mut sentinel = b"after".as_slice();
        assert_eq!(parser.bytes_needed(), 0);
        assert_eq!(parser.feed(&mut sentinel), ParseStatus::Done(&target));
        assert_eq!(sentinel, b"after");
        assert_eq!(parser.finish(), Ok(target));
    }
}

#[test]
fn all_nonzero_reply_codes_are_typed() {
    let assigned = [
        ReplyError::GeneralFailure,
        ReplyError::ConnectionNotAllowed,
        ReplyError::NetworkUnreachable,
        ReplyError::HostUnreachable,
        ReplyError::ConnectionRefused,
        ReplyError::TtlExpired,
        ReplyError::CommandNotSupported,
        ReplyError::AddressTypeNotSupported,
    ];
    for code in 1..=255u8 {
        let mut parser = ReplyParser::new();
        let packet = [5, code, 0, 1, 0, 0, 0, 0, 0, 0, 0xff];
        let mut input = packet.as_slice();
        let expected = CodecError::Reply(
            assigned
                .get(usize::from(code - 1))
                .copied()
                .unwrap_or(ReplyError::Unassigned(code)),
        );
        assert_eq!(parser.feed(&mut input), ParseStatus::Error(expected));
        assert_eq!(parser.bytes_needed(), 0);
        assert_eq!(parser.feed(&mut input), ParseStatus::Error(expected));
        assert_eq!(input, [0xff]);
        assert_eq!(parser.finish(), Err(expected));
    }
}

#[test]
fn malformed_replies_are_rejected() {
    for (input, error) in [
        (
            [4, 0, 0, 1].as_slice(),
            CodecError::InvalidVersion {
                expected: 5,
                actual: 4,
            },
        ),
        (&[5, 0, 0xff, 1], CodecError::InvalidReserved),
        (&[5, 0, 0, 0xff], CodecError::UnknownAddressType(0xff)),
        // 256 cannot be represented in the wire length field.
        (&[5, 0, 0, 3, 0], CodecError::InvalidDomainLength),
    ] {
        let mut parser = ReplyParser::new();
        assert_eq!(parser.feed(&mut &input[..]), ParseStatus::Error(error));
        assert_eq!(parser.finish(), Err(error));
    }
    for (_, address) in address_cases() {
        let reply = [b"\x05\x00\x00".as_slice(), address].concat();
        for end in 0..reply.len() {
            let mut parser = ReplyParser::new();
            assert_eq!(parser.feed(&mut &reply[..end]), ParseStatus::NeedMore);
            assert_eq!(parser.finish(), Err(CodecError::Truncated));
        }
    }
}

#[test]
fn domain_reply_is_bounded_by_one_octet_length() {
    assert_eq!(
        TargetAddr::domain(b"", 1),
        Err(CodecError::InvalidDomainLength)
    );
    assert_eq!(
        TargetAddr::domain([b'a'; 256], 1),
        Err(CodecError::InvalidDomainLength)
    );

    let target = TargetAddr::domain([b'a'; 255], 0x0102).unwrap();
    let mut packet = vec![5, 0, 0, 3, 255];
    packet.extend([b'a'; 255]);
    packet.extend([1, 2, 3, 4, 5, 6]);
    let mut input = packet.as_slice();
    let mut parser = ReplyParser::new();
    assert_eq!(parser.feed(&mut input), ParseStatus::Done(&target));
    assert_eq!(parser.finish(), Ok(target));
    assert_eq!(packet.len() - input.len(), MAX_REPLY_LEN);
    assert_eq!(input, [3, 4, 5, 6]);
}

#[test]
fn udp_datagram_wire_format_and_errors() {
    for (target, address) in address_cases() {
        let mut packet = vec![0xff; 64];
        encode_udp_datagram(&target, b"data", &mut packet);
        assert_eq!(
            packet,
            [b"\x00\x00\x00".as_slice(), address, b"data"].concat()
        );
        let (decoded, payload) = decode_udp_datagram(&packet).unwrap();
        assert_eq!(decoded, target);
        assert_eq!(payload, b"data");
        assert!(std::ptr::eq(payload, &packet[packet.len() - 4..]));
        for end in 0..packet.len() - 4 {
            assert_eq!(
                decode_udp_datagram(&packet[..end]),
                Err(CodecError::Truncated)
            );
        }
    }
    for (packet, error) in [
        ([1, 0, 0, 1].as_slice(), CodecError::InvalidReserved),
        (&[0, 1, 0, 1], CodecError::InvalidReserved),
        (&[0, 0, 1, 1], CodecError::FragmentationUnsupported(1)),
        (&[0, 0, 0x80, 1], CodecError::FragmentationUnsupported(0x80)),
        (&[0, 0, 0, 0xff], CodecError::UnknownAddressType(0xff)),
        (&[0, 0, 0, 3, 0], CodecError::InvalidDomainLength),
    ] {
        assert_eq!(decode_udp_datagram(packet), Err(error));
    }
}

proptest! {
    #[test]
    fn arbitrary_reply_is_panic_free_and_chunk_independent(
        packet in proptest::collection::vec(any::<u8>(), 0..1024),
        chunk_len in 1..=64usize,
        valid_header in proptest::option::of(prop_oneof![Just(1u8), Just(3u8), Just(4u8)]),
    ) {
        let packet = if let Some(atyp) = valid_header {
            [[5, 0, 0, atyp].as_slice(), &packet].concat()
        } else {
            packet
        };
        let mut whole = ReplyParser::new();
        let mut rest = packet.as_slice();
        let _ = whole.feed(&mut rest);

        let mut chunked = ReplyParser::new();
        let mut consumed = 0;
        for mut chunk in packet.chunks(chunk_len) {
            let before = chunk.len();
            let status = chunked.feed(&mut chunk);
            consumed += before - chunk.len();
            if status != ParseStatus::NeedMore {
                break;
            }
        }
        prop_assert_eq!(consumed, packet.len() - rest.len());
        prop_assert!(consumed <= MAX_REPLY_LEN);
        prop_assert_eq!(chunked.finish(), whole.finish());
    }

    #[test]
    fn udp_round_trip(
        target in prop_oneof![
            (any::<[u8; 4]>(), any::<u16>())
                .prop_map(|(ip, port)| TargetAddr::Ip(Ipv4Addr::from(ip).into(), port)),
            (any::<[u8; 16]>(), any::<u16>())
                .prop_map(|(ip, port)| TargetAddr::Ip(Ipv6Addr::from(ip).into(), port)),
            (proptest::collection::vec(any::<u8>(), 1..=255), any::<u16>())
                .prop_map(|(name, port)| TargetAddr::domain(name, port).unwrap()),
        ],
        payload in proptest::collection::vec(any::<u8>(), 0..1500),
    ) {
        let mut encoded = Vec::new();
        encode_udp_datagram(&target, &payload, &mut encoded);
        prop_assert_eq!(decode_udp_datagram(&encoded), Ok((target, payload.as_slice())));
    }
}
