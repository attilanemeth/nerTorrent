use super::*;

#[test]
fn round_trips_portable_paths_and_encodes_in_sorted_order() {
    let mut record = OwnedLinks::default();
    for (path, target) in [
        ("root/local", "."),
        ("root/sub/parent", ".."),
        ("root/é/alias", "../payload"),
        ("alias", "payload"),
    ] {
        record.insert(path, target).unwrap();
    }
    assert_eq!(record.entries().next(), Some(("alias", "payload")));
    assert_eq!(OwnedLinks::decode(&record.encode()), Ok(record));
    let empty = OwnedLinks::default();
    assert_eq!(OwnedLinks::decode(&empty.encode()), Ok(empty));
}

#[test]
fn rejects_excessive_record_size_count_and_field_length() {
    use OwnedLinksError::Limit;

    assert_eq!(
        OwnedLinks::decode(&vec![0; OwnedLinks::MAX_BYTES + 1]),
        Err(Limit)
    );
    let mut excessive_count = HEADER.to_vec();
    excessive_count.extend_from_slice(&((MAX_ENTRIES + 1) as u32).to_le_bytes());
    assert_eq!(OwnedLinks::decode(&excessive_count), Err(Limit));
    let oversized = vec![b'x'; MAX_PATH_BYTES + 1];
    assert_eq!(OwnedLinks::decode(&wire(&[(&oversized, b"x")])), Err(Limit));
    assert_eq!(OwnedLinks::decode(&wire(&[(b"x", &oversized)])), Err(Limit));
}

#[test]
fn rejects_truncation_trailing_bytes_and_unknown_version() {
    let mut bytes = wire(&[(b"root/link", b"target")]);
    for length in 0..bytes.len() {
        assert_eq!(
            OwnedLinks::decode(&bytes[..length]),
            Err(OwnedLinksError::Malformed)
        );
    }
    bytes.push(0);
    assert_eq!(OwnedLinks::decode(&bytes), Err(OwnedLinksError::Malformed));
    bytes.pop();
    bytes[HEADER.len() - 1] += 1;
    assert_eq!(OwnedLinks::decode(&bytes), Err(OwnedLinksError::Version));
    bytes[0] = b'?';
    assert_eq!(OwnedLinks::decode(&bytes), Err(OwnedLinksError::Malformed));
}

#[test]
fn rejects_duplicate_unsorted_or_unsafe_paths() {
    use OwnedLinksError::Malformed;

    for entries in [
        &[(b"a".as_slice(), b"b".as_slice()), (b"a", b"c")][..],
        &[(b"b", b"c"), (b"a", b"b")],
        &[(b"../link", b"target")],
        &[(b"root//link", b"target")],
        &[(b"root/./link", b"target")],
        &[(b"/link", b"target")],
        &[(b"", b"target")],
        &[(b"root/link", b"")],
        &[(b"root/link", b"../../target")],
        &[(b"root/link", b"a/../target")],
        &[(b"root/link", b"/target")],
        &[(b"root/link", b"dir\\target")],
        &[(b"root/link", b"C:target")],
        &[(b"root/link", b"t\0arget")],
        &[(b"root/link", b"\xff")],
    ] {
        assert_eq!(OwnedLinks::decode(&wire(entries)), Err(Malformed));
    }
}

fn wire(entries: &[(&[u8], &[u8])]) -> Vec<u8> {
    let mut bytes = HEADER.to_vec();
    bytes.extend_from_slice(&(entries.len() as u32).to_le_bytes());
    for &(path, target) in entries {
        for field in [path, target] {
            bytes.extend_from_slice(&(field.len() as u16).to_le_bytes());
            bytes.extend_from_slice(field);
        }
    }
    bytes
}
