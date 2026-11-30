use nt_bencode::OwnedValue as V;

use super::*;

fn root() -> V {
    V::dict()
        .with("version", FORMAT_VERSION)
        .with("info_v1", &[1; 20][..])
        .with("save_path", "/tmp")
        .with("piece_count", 2)
        .with("have", &[0][..])
        .with("files", &[0; FILE_STATE_BYTES][..])
}

fn seal(mut body: Vec<u8>) -> Vec<u8> {
    let digest = sha256(&body);
    body.extend_from_slice(digest.as_bytes());
    body
}

fn decode_value(value: V) -> Result<ResumeData, ResumeError> {
    ResumeData::decode(&seal(value.to_bytes()))
}

#[test]
fn version_and_extensions() {
    assert_eq!(
        decode_value(root().with("version", 2)),
        Err(ResumeError::UnsupportedVersion(2))
    );
    for version in [i64::MIN, 0, i64::MAX] {
        assert_eq!(
            decode_value(root().with("version", version)),
            Err(ResumeError::UnsupportedVersion(version))
        );
    }
    let normal = decode_value(root());
    assert!(normal.is_ok());
    assert_eq!(
        decode_value(root().with("extension", V::dict().with("opaque", "data"))),
        normal
    );
    assert_eq!(
        decode_value(root().with("stats", V::dict().with("extra_counter", -1))),
        normal
    );
}

#[test]
fn ignores_unknown_keys_in_records_with_ban_metadata() {
    let address = [192, 0, 2, 1];
    let entry = V::dict().with("ip", address.as_slice()).with("reason", 1);
    let document = root().with("banned", V::List(vec![address.as_slice().into()]));
    let normal = document
        .clone()
        .with("ban_metadata", V::List(vec![entry.clone()]));
    let extended = document.with("future_key", 1).with(
        "ban_metadata",
        V::List(vec![entry.with("future_field", V::dict().with("data", 2))]),
    );
    let normal = decode(&seal(normal.to_bytes()));
    assert!(normal.is_ok());
    assert_eq!(decode(&seal(extended.to_bytes())), normal);
}

#[test]
fn rejects_invalid_ban_metadata() {
    let ip = [192, 0, 2, 1];
    let valid = V::dict().with("ip", ip.as_slice());
    let document = root().with("banned", V::List(vec![ip.as_slice().into()]));
    for (entries, error) in [
        (0.into(), InvalidField("ban_metadata")),
        (V::List(vec![0.into()]), InvalidField("ban_metadata")),
        (V::List(vec![V::dict()]), MissingField("ban_metadata.ip")),
        (
            V::List(vec![valid.clone().with("ip", "short")]),
            InvalidField("ban_metadata.ip"),
        ),
        (
            V::List(vec![valid.clone().with("ip", &[192, 0, 2, 2][..])]),
            InvalidField("ban_metadata.ip"),
        ),
        (
            V::List(vec![valid.clone(), valid.clone()]),
            InvalidField("ban_metadata.ip"),
        ),
        (
            V::List(vec![valid.clone().with("reason", -1)]),
            InvalidField("reason"),
        ),
        (
            V::List(vec![valid.clone().with("reason", i64::from(u32::MAX) + 1)]),
            InvalidField("reason"),
        ),
        (
            V::List(vec![valid.with("timestamp", "0")]),
            InvalidField("timestamp"),
        ),
    ] {
        let encoded = seal(document.clone().with("ban_metadata", entries).to_bytes());
        assert_eq!(decode(&encoded), Err(error));
    }
}

#[test]
fn encode_caps_bans_and_keeps_only_retained_metadata() -> Result<(), ResumeError> {
    let mut data = decode_value(root())?;
    data.banned_peers = (0..MAX_BANNED_PEERS)
        .map(|i| IpAddr::from((i as u32).to_be_bytes()))
        .collect();
    let ban_metadata = data
        .banned_peers
        .iter()
        .map(|&ip| {
            (
                ip,
                BanMetadata {
                    reason: Some(u32::MAX),
                    timestamp: Some(i64::MIN),
                },
            )
        })
        .collect();
    let mut record = ResumeRecord { data, ban_metadata };
    assert_eq!(decode(&record.encode()?), Ok(record.clone()));

    let newest = IpAddr::from([192, 0, 2, 1]);
    let oldest = record.data.banned_peers[0];
    let orphan = IpAddr::from([192, 0, 2, 2]);
    record.data.banned_peers.insert(0, newest);
    record.ban_metadata.insert(
        newest,
        BanMetadata {
            reason: Some(1),
            timestamp: Some(42),
        },
    );
    record.ban_metadata.insert(orphan, BanMetadata::default());
    let decoded = decode(&record.encode()?)?;
    assert_eq!(decoded.data.banned_peers.len(), MAX_BANNED_PEERS);
    assert_eq!(decoded.ban_metadata.len(), MAX_BANNED_PEERS);
    assert_eq!(decoded.data.banned_peers.last(), Some(&newest));
    assert!(decoded.ban_metadata.contains_key(&newest));
    assert!(!decoded.ban_metadata.contains_key(&oldest));
    assert!(!decoded.ban_metadata.contains_key(&orphan));

    let bare = ResumeData::decode(&record.data.encode())?;
    assert_eq!(bare.banned_peers, record.data.banned_peers[1..]);
    Ok(())
}

#[test]
fn envelope_and_bencode_limits() {
    assert_eq!(decode(&[0; 31]), Err(ResumeError::Checksum));
    let mut encoded = seal(root().to_bytes());
    encoded[10] ^= 1;
    assert_eq!(decode(&encoded), Err(ResumeError::Checksum));
    assert_eq!(
        decode(&vec![0; MAX_RECORD_BYTES + 1]),
        Err(ResumeError::TooLarge)
    );
    assert_eq!(decode_value(V::List(Vec::new())), Err(InvalidField("root")));

    for bad in [
        b"d1:ai1e1:ai2ee".as_slice(),
        b"d1:ai01ee",
        b"dee",
        b"d1:a2:xe",
    ] {
        assert!(matches!(
            decode(&seal(bad.to_vec())),
            Err(ResumeError::Bencode(_))
        ));
    }
    let mut nesting = vec![b'l'; MAX_DEPTH + 1];
    nesting.extend(std::iter::repeat_n(b'e', MAX_DEPTH + 1));
    assert!(matches!(
        decode(&seal(nesting)),
        Err(ResumeError::Bencode(nt_bencode::Error {
            kind: nt_bencode::ErrorKind::TooDeep,
            ..
        }))
    ));
    let mut wide = b"d1:xl".to_vec();
    for _ in 0..MAX_TOKENS {
        wide.extend_from_slice(b"3:dee");
    }
    wide.extend_from_slice(b"ee");
    assert_eq!(decode(&seal(wide)), Err(ResumeError::TooManyTokens));
}

#[test]
fn missing_required_fields() {
    for (key, field) in [
        ("info_v1", "info_v1 or info_v2"),
        ("save_path", "save_path"),
        ("files", "files"),
        ("have", "have"),
        ("piece_count", "piece_count"),
        ("version", "version"),
    ] {
        let V::Dict(mut fields) = root() else {
            unreachable!()
        };
        fields.remove(key.as_bytes());
        assert_eq!(decode_value(V::Dict(fields)), Err(MissingField(field)));
    }
}

#[test]
fn malformed_scalar_fields() {
    for (key, value) in [
        ("auto_managed", V::Int(2)),
        ("files", 1.into()),
        ("files", "bad size".into()),
        ("have", 2.into()),
        ("have", "".into()),
        ("have", (&[0x01][..]).into()),
        ("info_v1", "short".into()),
        ("info_v2", (&[0; 31][..]).into()),
        ("paused", "true".into()),
        ("piece_count", (-1).into()),
        ("piece_count", (i64::from(u32::MAX) + 1).into()),
        ("piece_count", "".into()),
        ("queue_position", (-1).into()),
        ("queue_position", (i64::from(u32::MAX) + 1).into()),
        ("save_path", "".into()),
        ("save_path", "path\0".into()),
        ("save_path", (&[0xff][..]).into()),
        ("save_path_encoding", 999.into()),
        ("save_path_encoding", "utf8".into()),
        ("sequential", (-1).into()),
        ("streaming", 2.into()),
        ("version", "1".into()),
    ] {
        assert_eq!(
            decode_value(root().with(key, value)),
            Err(InvalidField(key))
        );
    }
    let mut mtime = vec![0; FILE_STATE_BYTES];
    mtime[16..].copy_from_slice(&NANOS_PER_SECOND.to_be_bytes());
    assert_eq!(
        decode_value(root().with("files", mtime)),
        Err(InvalidField("files.mtime"))
    );
}

#[test]
#[cfg(unix)]
fn unix_native_path_rejects_utf8() {
    assert_eq!(
        decode_value(root().with("save_path_encoding", 1)),
        Err(InvalidField("save_path"))
    );
}

#[test]
#[cfg(windows)]
fn windows_native_path_rejects_incomplete_code_unit() {
    // An unpaired surrogate is valid as a native path. The trailing byte is not.
    let path = &[0x00, 0xd8, 0x41][..];
    assert_eq!(
        decode_value(root().with("save_path", path).with("save_path_encoding", 2)),
        Err(InvalidField("save_path"))
    );
}

#[test]
fn malformed_optional_fields() {
    let tier = |entry| V::List(vec![V::List(vec![entry])]);
    for (key, value) in [
        ("banned", 0.into()),
        ("banned", V::List(vec![1.into()])),
        ("banned", V::List(vec!["abcde".into()])),
        ("file_priorities", 0.into()),
        ("file_priorities", (&[8][..]).into()),
        ("file_priorities", (&[1, 1][..]).into()),
        ("piece_priorities", (&[1][..]).into()),
        ("piece_priorities", (&[1, 255][..]).into()),
        ("partial", 0.into()),
        ("piece_layers", 0.into()),
        ("stats", 0.into()),
        ("trackers", 0.into()),
        ("trackers", V::List(vec![1.into()])),
        ("trackers", V::List(vec![V::List(vec![])])),
        ("trackers", tier("udp:/announce".into())),
        ("trackers", tier("http:// tracker.example".into())),
        ("url_seeds", 0.into()),
        ("url_seeds", V::List(vec![1.into()])),
        ("url_seeds", V::List(vec!["http://seed.example/\n".into()])),
    ] {
        assert_eq!(
            decode_value(root().with(key, value)),
            Err(InvalidField(key))
        );
    }
    for (key, value) in [
        ("active_secs", V::Int(1)),
        ("added_at", "1".into()),
        ("completed_at", "1".into()),
        ("downloaded", "short".into()),
        ("seeding_secs", "short".into()),
        ("uploaded", "short".into()),
    ] {
        assert_eq!(
            decode_value(root().with("stats", V::dict().with(key, value))),
            Err(InvalidField(key))
        );
    }
}

#[test]
fn malformed_partial_maps_and_layers() {
    let blocks = |count: u32, bits| [count.to_be_bytes().as_slice(), &[bits]].concat();
    let good = blocks(2, 0x80);
    for (index, block_map) in [
        (vec![0], good.clone()),
        (2u32.to_be_bytes().to_vec(), good.clone()),
        (vec![0; 4], vec![0; 3]),
        (vec![0; 4], blocks(2, 0x01)),  // Spare bit.
        (vec![0; 4], blocks(2, 0x00)),  // No completed blocks.
        (vec![0; 4], blocks(2, 0xc0)),  // All blocks completed.
        (vec![0; 4], blocks(10, 0x80)), // Wrong byte length.
    ] {
        assert_eq!(
            decode_value(root().with("partial", V::dict().with(index, block_map))),
            Err(InvalidField("partial"))
        );
    }
    let partial = V::dict().with(vec![0; 4], good);
    assert_eq!(
        decode_value(
            root()
                .with("partial", partial.clone())
                .with("have", &[0x80][..])
        ),
        Err(InvalidField("partial"))
    );
    assert!(decode_value(root().with("partial", partial)).is_ok());

    let layers = V::dict().with(vec![0; Id32::LEN], vec![0; 2 * Id32::LEN]);
    assert_eq!(
        decode_value(root().with("piece_layers", layers)),
        Err(InvalidField("piece_layers"))
    );
    for (key, hashes) in [
        (vec![0; 31], V::Bytes(vec![0; 64])),
        (vec![0; 32], 0.into()),
        (vec![0; 32], vec![0; 32].into()),
        (vec![0; 32], vec![0; 65].into()),
    ] {
        assert_eq!(
            decode_value(
                root()
                    .with("info_v2", &[0; 32][..])
                    .with("piece_layers", V::dict().with(key, hashes))
            ),
            Err(InvalidField("piece_layers"))
        );
    }
}

#[test]
fn field_limits() {
    let url = V::from("http://host.example");
    let oversized_url =
        V::from(format!("http://host.example/{}", "x".repeat(MAX_URL_BYTES)).into_bytes());
    for (field, document) in [
        (
            "ban_metadata",
            root().with(
                "ban_metadata",
                V::List(vec![V::dict(); MAX_BANNED_PEERS + 1]),
            ),
        ),
        (
            "banned",
            root().with(
                "banned",
                V::List(vec![V::from(&[0; 4][..]); MAX_BANNED_PEERS + 1]),
            ),
        ),
        (
            "partial",
            root().with(
                "partial",
                V::dict().with(vec![0; 4], (MAX_BLOCKS + 1).to_be_bytes().to_vec()),
            ),
        ),
        (
            "piece_count",
            root().with("piece_count", i64::from(MAX_PIECES) + 1),
        ),
        (
            "piece_layers",
            root()
                .with("info_v2", &[0; 32][..])
                .with("piece_layers", V::dict().with(vec![0; 32], vec![0; 96])),
        ),
        (
            "save_path",
            root().with("save_path", vec![b'x'; MAX_PATH_BYTES + 1]),
        ),
        (
            "trackers",
            root().with(
                "trackers",
                V::List(vec![V::List(vec![url.clone(); MAX_TRACKERS + 1])]),
            ),
        ),
        (
            "url_seeds",
            root().with("url_seeds", V::List(vec![url.clone(); MAX_URL_SEEDS + 1])),
        ),
        (
            "url_seeds",
            root().with("url_seeds", V::List(vec![oversized_url])),
        ),
    ] {
        assert_eq!(decode_value(document), Err(FieldLimit(field)));
    }
    assert_eq!(
        decode_value(root().with("files", vec![0; FILE_STATE_BYTES * (MAX_FILES + 1)])),
        Err(FieldLimit("files"))
    );

    for (field, max) in [
        ("partial", MAX_PARTIAL_PIECES),
        ("piece_layers", MAX_LAYERS),
    ] {
        let items = (0..=max).map(|i| (i.to_be_bytes().to_vec(), V::from("")));
        let document = root()
            .with("info_v2", &[0; 32][..])
            .with(field, V::Dict(items.collect()));
        assert_eq!(decode_value(document), Err(FieldLimit(field)));
    }
}
