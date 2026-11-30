use nt_bencode::OwnedValue as B;
use nt_core::{Id20, Id32, InfoHash};

use super::*;

fn v1_fixture() -> Metainfo {
    Metainfo::from_info_bytes(
        &B::dict()
            .with("name", "test")
            .with("length", 11)
            .with("piece length", 8)
            .with("pieces", vec![0; 40])
            .to_bytes(),
    )
    .unwrap()
}

#[test]
fn encodes_the_raw_v1_hash_and_preserves_the_seed_path_and_query() {
    let mut meta = v1_fixture();
    meta.info_hash = InfoHash::V1(Id20(*b"aZ09-._~ /+&=%?#\0\xff\x80\n"));
    let seed = SeedUrl::parse("https://seed.test/files/?token=a%2Fb#fragment").unwrap();
    let request = Request::new(&seed, &meta, PieceIndex(1), &[]).unwrap();
    assert_eq!(
        request.url().as_str(),
        "https://seed.test/files/?token=a%2Fb&info_hash=aZ09-._~%20%2F%2B%26%3D%25%3F%23%00%FF%80%0A&piece=1"
    );
    assert_eq!(request.expected_len(), 3);
}

#[test]
fn uses_hybrid_v1_hash_and_sums_inclusive_ranges_in_request_order() {
    let info = v2_info().with("length", 8).with("pieces", vec![0; 20]);
    let meta = Metainfo::from_verified_info_bytes(
        &info.to_bytes(),
        InfoHash::Hybrid {
            v1: Id20([b'H'; 20]),
            v2: Id32([b'v'; 32]),
        },
    )
    .unwrap();
    let seed = SeedUrl::parse("https://seed.test/seed.php?").unwrap();
    let request = Request::new(&seed, &meta, PieceIndex(0), &[6..=7, 0..=0, 2..=4]).unwrap();
    assert_eq!(
        request.url().query().unwrap(),
        "info_hash=HHHHHHHHHHHHHHHHHHHH&piece=0&ranges=6-7,0-0,2-4"
    );
    assert_eq!(request.expected_len(), 6);
}

fn v2_info() -> B {
    B::dict()
        .with("name", "test")
        .with("piece length", 16384)
        .with("meta version", 2)
        .with(
            "file tree",
            B::dict().with(
                "test",
                B::dict().with(
                    "",
                    B::dict().with("length", 8).with("pieces root", vec![1; 32]),
                ),
            ),
        )
}

#[test]
fn refuses_v2_only() {
    let meta = Metainfo::from_info_bytes(&v2_info().to_bytes()).unwrap();
    let seed = SeedUrl::parse("https://seed.test/seed.php").unwrap();
    assert_eq!(
        Request::new(&seed, &meta, PieceIndex(0), &[]).unwrap_err(),
        RequestError::V2Only
    );
}

#[test]
fn rejects_invalid_piece_and_ranges() {
    let meta = v1_fixture();
    let seed = SeedUrl::parse("https://seed.test/seed.php").unwrap();
    assert_eq!(
        Request::new(&seed, &meta, PieceIndex(2), &[]).unwrap_err(),
        RequestError::InvalidPiece(PieceIndex(2))
    );
    for (start, end) in [(2, 1), (0, 3), (0, u32::MAX)] {
        let range = start..=end;
        assert_eq!(
            Request::new(&seed, &meta, PieceIndex(1), std::slice::from_ref(&range)).unwrap_err(),
            RequestError::InvalidRange {
                start,
                end,
                piece_len: 3
            }
        );
    }
}

#[test]
fn rejects_overflow_in_the_sum_of_range_lengths() {
    const PIECE_LEN: u32 = 256 * 1024 * 1024;
    let meta = Metainfo::from_info_bytes(
        &B::dict()
            .with("name", "test")
            .with("length", i64::from(PIECE_LEN))
            .with("piece length", i64::from(PIECE_LEN))
            .with("pieces", vec![0; 20])
            .to_bytes(),
    )
    .unwrap();
    let seed = SeedUrl::parse("https://seed.test/seed.php").unwrap();
    let ranges = [const { 0..=PIECE_LEN - 1 }; 16];
    assert_eq!(
        Request::new(&seed, &meta, PieceIndex(0), &ranges).unwrap_err(),
        RequestError::LengthOverflow
    );
}

#[test]
fn validates_exact_payload_length_and_body_limit() {
    assert_eq!(
        validate_response(200, 2, b"\0\xff", 2),
        Ok(Outcome::Data(b"\0\xff".as_slice()))
    );
    for (body, actual) in [(b"x".as_slice(), 1), (b"xxx", 3)] {
        assert_eq!(
            validate_response(200, 2, body, 3),
            Err(ResponseError::WrongLength {
                expected: 2,
                actual
            })
        );
    }
    assert_eq!(
        validate_response(200, 2, b"xx", 1),
        Err(ResponseError::BodyTooLarge)
    );
    assert_eq!(
        validate_response(200, 2, b"xxx", 2),
        Err(ResponseError::BodyTooLarge)
    );
    for status in [206, 302, 404, 500] {
        assert_eq!(
            validate_response(status, 2, b"xx", 2),
            Err(ResponseError::Status(status))
        );
    }
}

#[test]
fn parses_and_clamps_retry_seconds() {
    for (body, seconds) in [
        (b"0".as_slice(), 1),
        (b"1", 1),
        (b"0042", 42),
        (b"3600", 3600),
        (b"3601", 3600),
        (b"18446744073709551615", 3600),
    ] {
        assert_eq!(
            validate_response(503, 16_384, body, 20),
            Ok(Outcome::RetryAfter(Duration::from_secs(seconds)))
        );
    }
}

#[test]
fn rejects_malformed_or_oversized_retry_bodies() {
    for body in [
        b"".as_slice(),
        b"-1",
        b"+1",
        b"1.5",
        b" 42",
        b"42\n",
        b"1\0",
        b"\xff",
        b"1e2",
        b"18446744073709551616",
    ] {
        assert_eq!(
            validate_response(503, 2, body, 1024),
            Err(ResponseError::InvalidRetryDelay)
        );
    }
    assert_eq!(
        validate_response(503, 2, b"000000000000000000001", 1024),
        Err(ResponseError::BodyTooLarge)
    );
    assert_eq!(
        validate_response(503, 2, b"123", 2),
        Err(ResponseError::BodyTooLarge)
    );
}
