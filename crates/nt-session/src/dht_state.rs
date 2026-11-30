//! The DHT's persisted state: the good routing-table nodes of the last run, in
//! `<state_dir>/dht.dat`.
//!
//! The file is one bencoded dictionary:
//!
//! ```text
//! d5:nodes   <26-byte records: 20 B node id, 4 B IPv4, 2 B port (big endian)>
//!  6:nodes6  <38-byte records: 20 B node id, 16 B IPv6, 2 B port>
//!  7:version i1e e
//! ```
//!
//! Loading never fails the session: a missing, unreadable, oversized or malformed file yields
//! no nodes (the caller logs it). Writing is atomic: a temporary sibling is written and
//! synced, renamed over the old file, and on Unix the directory is synced too, so a crash
//! leaves either the old or the new table, never a torn one.

use std::collections::BTreeSet;
use std::fs::{self, File};
use std::io::{self, Read, Write};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use nt_bencode::{Decoder, OwnedValue};
use nt_core::net::host_key;
use nt_dht::NodeId;

/// File name inside the state directory (the IPv4 node's; the IPv6 node of a dual-stack
/// session keeps its own, so the two never overwrite each other).
pub(crate) const FILE_NAME: &str = "dht.dat";
const FILE_NAME_V6: &str = "dht6.dat";
const VERSION: i64 = 1;
/// More nodes than any snapshot holds (`good_nodes` returns at most 200); also bounds a
/// hostile or damaged file.
const MAX_NODES: usize = 256;
const MAX_FILE_BYTES: u64 = 64 * 1024;
const REC4: usize = 26;
const REC6: usize = 38;

/// Name of the state file of the IPv4 (`v6 == false`) or IPv6 node.
const fn file_name(v6: bool) -> &'static str {
    if v6 { FILE_NAME_V6 } else { FILE_NAME }
}

/// Path of the DHT state file of one node under `dir`.
pub(crate) fn path(dir: &Path, v6: bool) -> PathBuf {
    dir.join(file_name(v6))
}

/// Encodes `nodes` (at most [`MAX_NODES`]).
pub(crate) fn encode(nodes: &[(NodeId, SocketAddr)]) -> Vec<u8> {
    let mut v4 = Vec::new();
    let mut v6 = Vec::new();
    for (id, addr) in nodes.iter().take(MAX_NODES) {
        let (buf, ip): (&mut Vec<u8>, Vec<u8>) = match addr.ip().to_canonical() {
            IpAddr::V4(ip) => (&mut v4, ip.octets().to_vec()),
            IpAddr::V6(ip) => (&mut v6, ip.octets().to_vec()),
        };
        buf.extend_from_slice(&id.0);
        buf.extend_from_slice(&ip);
        buf.extend_from_slice(&addr.port().to_be_bytes());
    }
    OwnedValue::dict()
        .with("nodes", v4)
        .with("nodes6", v6)
        .with("version", VERSION)
        .to_bytes()
}

/// Decodes a file's bytes; `None` if it is not a valid version-1 state.
pub(crate) fn decode(bytes: &[u8]) -> Option<Vec<(NodeId, SocketAddr)>> {
    let root = Decoder { max_depth: 4 }.decode(bytes).ok()?;
    let dict = root.as_dict()?;
    if dict.get_int(b"version")? != VERSION {
        return None;
    }
    let v4 = dict.get_bytes(b"nodes").unwrap_or_default();
    let v6 = dict.get_bytes(b"nodes6").unwrap_or_default();
    if v4.len() % REC4 != 0 || v6.len() % REC6 != 0 || v4.len() / REC4 + v6.len() / REC6 > MAX_NODES
    {
        return None;
    }
    let mut out = Vec::new();
    for r in v4.as_chunks::<REC4>().0 {
        let ip = Ipv4Addr::new(r[20], r[21], r[22], r[23]);
        out.extend(record(r, IpAddr::V4(ip), [r[24], r[25]]));
    }
    for r in v6.as_chunks::<REC6>().0 {
        let mut o = [0u8; 16];
        o.copy_from_slice(&r[20..36]);
        out.extend(record(r, IpAddr::V6(Ipv6Addr::from(o)), [r[36], r[37]]));
    }
    // The snapshot is nearest-first. Use its first contact per host, including
    // when the caller reuses these addresses as bootstrap seeds before probing.
    let mut hosts = BTreeSet::new();
    out.retain(|(_, addr)| hosts.insert(host_key(addr.ip())));
    Some(out)
}

/// One record; `None` for an address we would never contact (port 0, unspecified,
/// multicast, broadcast, an IPv4-mapped IPv6 address): the file is untrusted input.
fn record(r: &[u8], ip: IpAddr, port: [u8; 2]) -> Option<(NodeId, SocketAddr)> {
    let port = u16::from_be_bytes(port);
    let bad = port == 0
        || ip.is_unspecified()
        || ip.is_multicast()
        || match ip {
            IpAddr::V4(v4) => v4.is_broadcast(),
            IpAddr::V6(v6) => v6.to_ipv4_mapped().is_some(),
        };
    if bad {
        return None;
    }
    let mut id = [0u8; 20];
    id.copy_from_slice(&r[..20]);
    Some((NodeId(id), SocketAddr::new(ip, port)))
}

/// Reads the saved nodes from `dir`. `Ok(None)` if there is no file, `Err` for a file that
/// cannot be read or is not valid (the caller ignores it and logs).
pub(crate) fn load(dir: &Path, v6: bool) -> io::Result<Option<Vec<(NodeId, SocketAddr)>>> {
    let p = path(dir, v6);
    let f = match File::open(&p) {
        Ok(f) => f,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e),
    };
    // One open, bounded read: the file can grow between a stat and a read.
    let mut bytes = Vec::new();
    f.take(MAX_FILE_BYTES + 1).read_to_end(&mut bytes)?;
    if bytes.len() as u64 > MAX_FILE_BYTES {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "file too large"));
    }
    decode(&bytes)
        .map(Some)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "corrupt DHT state"))
}

/// Writes `nodes` to `dir` atomically (creating `dir` if needed). Blocking.
pub(crate) fn save(dir: &Path, v6: bool, nodes: &[(NodeId, SocketAddr)]) -> io::Result<()> {
    fs::create_dir_all(dir)?;
    let target = path(dir, v6);
    // Unique per call: a periodic save and the shutdown save may overlap.
    static SEQ: AtomicU64 = AtomicU64::new(0);
    let temp = dir.join(format!(
        "{}.{}.{}.tmp",
        file_name(v6),
        std::process::id(),
        SEQ.fetch_add(1, Ordering::Relaxed)
    ));
    let result = (|| {
        let mut f = File::create(&temp)?;
        f.write_all(&encode(nodes))?;
        f.sync_all()?;
        drop(f);
        fs::rename(&temp, &target)
    })();
    if result.is_err() {
        let _ = fs::remove_file(&temp);
        return result;
    }
    // `fs::rename` replaces an existing target on every platform (MoveFileExW with
    // MOVEFILE_REPLACE_EXISTING on Windows). Directories can only be opened and synced on
    // Unix; best effort, the data itself is already synced.
    #[cfg(unix)]
    let _ = File::open(dir).and_then(|d| d.sync_all());
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> Vec<(NodeId, SocketAddr)> {
        vec![
            (NodeId([1; 20]), "1.2.3.4:6881".parse().unwrap()),
            (NodeId([2; 20]), "[2001:db8::1]:51413".parse().unwrap()),
            (NodeId([3; 20]), "9.9.9.9:1".parse().unwrap()),
        ]
    }

    #[test]
    fn old_state_keeps_only_the_first_contact_per_host() {
        let dir = tempfile::tempdir().expect("state directory");
        let nodes = [
            "127.0.0.1:6881",
            "127.0.0.1:6882",
            "127.0.0.2:6881",
            "[fd00:1::1]:6881",
            "[fd00:1::2]:6881",
            "[fd00:2::1]:6881",
        ]
        .map(|addr| addr.parse().expect("valid endpoint"));
        let contacts = std::array::from_fn::<_, 6, _>(|i| (NodeId([i as u8; 20]), nodes[i]));
        save(dir.path(), false, &contacts).expect("write legacy snapshot");
        let saved = load(dir.path(), false)
            .expect("read state file")
            .expect("saved contacts");
        assert_eq!(saved, [contacts[0], contacts[2], contacts[3], contacts[5]]);
    }

    #[test]
    fn oversize_file_is_rejected() {
        let dir = tempfile::tempdir().unwrap();
        let big = vec![0u8; MAX_FILE_BYTES as usize + 1];
        fs::write(path(dir.path(), false), &big).unwrap();
        let e = load(dir.path(), false).unwrap_err();
        assert_eq!(e.kind(), io::ErrorKind::InvalidData);
    }

    #[test]
    fn round_trip() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(load(dir.path(), false).unwrap(), None);
        save(dir.path(), false, &sample()).unwrap();
        let mut got = load(dir.path(), false).unwrap().unwrap();
        let mut want = sample();
        got.sort();
        want.sort();
        assert_eq!(got, want);
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 1, "no temp left");
        // Overwrites an existing file.
        save(dir.path(), false, &sample()[..1]).unwrap();
        assert_eq!(load(dir.path(), false).unwrap().unwrap().len(), 1);
    }

    #[test]
    fn drops_unusable_addresses() {
        let mut v4 = Vec::new();
        for (ip, port) in [
            ([1, 2, 3, 4], 0u16),
            ([0, 0, 0, 0], 6881),
            ([224, 0, 0, 1], 6881),
            ([255, 255, 255, 255], 6881),
            ([5, 6, 7, 8], 6881),
        ] {
            v4.extend_from_slice(&[9; 20]);
            v4.extend_from_slice(&ip);
            v4.extend_from_slice(&port.to_be_bytes());
        }
        let mut v6 = vec![7u8; 20];
        v6.extend_from_slice(&Ipv4Addr::new(1, 2, 3, 4).to_ipv6_mapped().octets());
        v6.extend_from_slice(&6881u16.to_be_bytes());
        let bytes = OwnedValue::dict()
            .with("nodes", v4)
            .with("nodes6", v6)
            .with("version", VERSION)
            .to_bytes();
        let got = decode(&bytes).unwrap();
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].1, "5.6.7.8:6881".parse().unwrap());
    }

    #[test]
    fn too_many_records_rejected() {
        let bytes = OwnedValue::dict()
            .with("nodes", vec![1u8; REC4 * (MAX_NODES + 1)])
            .with("version", VERSION)
            .to_bytes();
        assert!(decode(&bytes).is_none());
    }

    proptest::proptest! {
        #[test]
        fn decode_never_panics(bytes in proptest::collection::vec(proptest::prelude::any::<u8>(), 0..2048)) {
            let _ = decode(&bytes);
        }

        #[test]
        fn decode_mutated_valid_never_panics(
            idx in 0usize..512,
            val in proptest::prelude::any::<u8>(),
            cut in 0usize..512,
        ) {
            let mut b = encode(&sample());
            let i = idx % b.len();
            b[i] = val;
            b.truncate(b.len().saturating_sub(cut % 8));
            if let Some(nodes) = decode(&b) {
                for (_, a) in nodes {
                    proptest::prop_assert!(a.port() != 0 && !a.ip().is_unspecified());
                }
            }
        }

        #[test]
        fn decode_framed_garbage_never_panics(
            n4 in proptest::collection::vec(proptest::prelude::any::<u8>(), 0..400),
            n6 in proptest::collection::vec(proptest::prelude::any::<u8>(), 0..400),
        ) {
            let b = OwnedValue::dict().with("nodes", n4).with("nodes6", n6)
                .with("version", VERSION).to_bytes();
            let _ = decode(&b);
        }
    }

    #[test]
    fn rejects_damage() {
        let good = encode(&sample());
        assert!(decode(&good).is_some());
        assert!(decode(&good[..good.len() - 3]).is_none());
        assert!(decode(b"").is_none());
        assert!(decode(b"garbage").is_none());
        assert!(decode(b"d5:nodes3:abce").is_none());
        let wrong_version = OwnedValue::dict().with("version", 2i64).to_bytes();
        assert!(decode(&wrong_version).is_none());
        let ragged = OwnedValue::dict()
            .with("nodes", vec![0u8; REC4 + 1])
            .with("version", VERSION)
            .to_bytes();
        assert!(decode(&ragged).is_none());
        let dir = tempfile::tempdir().unwrap();
        fs::write(path(dir.path(), false), b"not bencode").unwrap();
        assert!(load(dir.path(), false).is_err());
    }
}
