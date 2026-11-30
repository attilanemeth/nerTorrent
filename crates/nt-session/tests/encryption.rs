//! MSE/PE end to end: policy combinations between sessions, plaintext fallback with
//! per-address memory, and hostile incoming connections.

#![allow(clippy::unwrap_used)]

use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::{Bytes, BytesMut};
use nt_bencode::OwnedValue;
use nt_core::Id20;
use nt_metainfo::Metainfo;
use nt_session::{
    DetailInclude, EncryptionPolicy, Session, SessionConfig, TorrentHandle, TorrentState,
};
use nt_wire::mse::{Initiator, Policy};
use nt_wire::{Handshake, Reserved};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

const PIECE: usize = 32 * 1024;

fn data(len: usize, seed: u64) -> Vec<u8> {
    let mut x = seed | 1;
    (0..len)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            (x >> 24) as u8
        })
        .collect()
}

fn make_torrent(file: &[u8]) -> Vec<u8> {
    let pieces: Vec<u8> = file
        .chunks(PIECE)
        .flat_map(|c| nt_hash::sha1(c).0)
        .collect();
    let info = OwnedValue::dict()
        .with("length", file.len() as i64)
        .with("name", "enc.bin")
        .with("piece length", PIECE as i64)
        .with("pieces", pieces);
    OwnedValue::dict().with("info", info).to_bytes()
}

fn config(listen: Option<SocketAddr>, enc: EncryptionPolicy) -> SessionConfig {
    SessionConfig {
        listen_addr: listen,
        enable_trackers: false,
        enable_dht: false,
        enable_portmap: false,
        store_buffer_bytes: 1024 * 1024,
        encryption: enc,
        handshake_timeout: Duration::from_secs(2),
        reconnect_backoff: Duration::from_millis(100),
        queue: nt_session::queue::QueueConfig::unlimited(),
        ..SessionConfig::default()
    }
}

async fn seeder(
    file: &[u8],
    torrent: &[u8],
    enc: EncryptionPolicy,
) -> (Session, TorrentHandle, tempfile::TempDir, SocketAddr) {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("enc.bin"), file).unwrap();
    let session = Session::new(config(Some("127.0.0.1:0".parse().unwrap()), enc))
        .await
        .unwrap();
    let addr = session.local_addr().unwrap();
    let meta = Metainfo::from_bytes(torrent).unwrap();
    let mut h = session.add_torrent(meta, dir.path()).unwrap();
    let st = tokio::time::timeout(Duration::from_secs(30), h.wait_active_seeding())
        .await
        .unwrap();
    assert_eq!(st.state, TorrentState::Seeding);
    (session, h, dir, addr)
}

/// Downloads from `seed_addr`; `None` if it did not finish within `wait`. Otherwise the
/// leecher's connected (encrypted, plaintext) peer counts, seen after the download.
async fn leech(
    file: &[u8],
    torrent: &[u8],
    enc: EncryptionPolicy,
    seed_addr: SocketAddr,
    wait: Duration,
) -> Option<(usize, usize)> {
    let dir = tempfile::tempdir().unwrap();
    let session = Session::new(config(None, enc)).await.unwrap();
    let meta = Metainfo::from_bytes(torrent).unwrap();
    let mut h = session.add_torrent(meta, dir.path()).unwrap();
    h.add_peers(vec![seed_addr]).await;
    let st = tokio::time::timeout(wait, h.wait_complete()).await.ok()?;
    assert_eq!(st.state, TorrentState::Seeding, "{st:?}");
    assert_eq!(st.hash_failures, 0);
    // The stats snapshot is refreshed about once a second.
    let mut counts = (0, 0);
    for _ in 0..40 {
        let s = h.stats();
        counts = (s.peers_encrypted, s.peers_plaintext);
        if counts != (0, 0) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    h.shutdown().await;
    assert_eq!(std::fs::read(dir.path().join("enc.bin")).unwrap(), file);
    Some(counts)
}

async fn combo(
    seed: EncryptionPolicy,
    leecher: EncryptionPolicy,
    wait: u64,
) -> Option<(usize, usize)> {
    let file = data(PIECE * 40 + 123, 7);
    let torrent = make_torrent(&file);
    let (_s, _h, _d, addr) = seeder(&file, &torrent, seed).await;
    leech(&file, &torrent, leecher, addr, Duration::from_secs(wait)).await
}

use EncryptionPolicy::{Disabled, Enabled, Required};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn enabled_to_enabled_is_obfuscated_with_plaintext_payload() {
    // The MSE handshake runs, both offer both methods, the responder picks plaintext.
    assert_eq!(combo(Enabled, Enabled, 30).await, Some((0, 1)));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn required_to_required_is_encrypted() {
    assert_eq!(combo(Required, Required, 30).await, Some((1, 0)));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn enabled_leecher_required_seeder_is_encrypted() {
    assert_eq!(combo(Required, Enabled, 30).await, Some((1, 0)));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn required_leecher_enabled_seeder_is_encrypted() {
    assert_eq!(combo(Enabled, Required, 30).await, Some((1, 0)));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn disabled_seeder_enabled_leecher_falls_back_to_plaintext() {
    assert_eq!(combo(Disabled, Enabled, 30).await, Some((0, 1)));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn enabled_seeder_disabled_leecher_is_plaintext() {
    assert_eq!(combo(Enabled, Disabled, 30).await, Some((0, 1)));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn disabled_to_disabled_is_plaintext() {
    assert_eq!(combo(Disabled, Disabled, 30).await, Some((0, 1)));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn required_leecher_cannot_use_disabled_seeder() {
    assert_eq!(combo(Disabled, Required, 5).await, None);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn required_seeder_refuses_plaintext_leecher() {
    assert_eq!(combo(Required, Disabled, 5).await, None);
}

// ---- a plaintext-only raw peer -------------------------------------------------------------

/// Accepts connections and records whether each began with the plaintext BitTorrent
/// handshake. Plaintext ones get a handshake back and are closed after 300 ms; others are
/// closed at once (a client that does not know MSE).
async fn plaintext_only_peer(info_hash: Id20) -> (SocketAddr, Arc<Mutex<Vec<bool>>>) {
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    let kinds = Arc::new(Mutex::new(Vec::new()));
    let k2 = Arc::clone(&kinds);
    tokio::spawn(async move {
        loop {
            let Ok((mut s, _)) = l.accept().await else {
                return;
            };
            let k = Arc::clone(&k2);
            tokio::spawn(async move {
                let mut b = [0u8; 20];
                if s.read_exact(&mut b).await.is_err() {
                    return;
                }
                let plain = b[0] == 19 && &b[1..20] == b"BitTorrent protocol";
                k.lock().unwrap().push(plain);
                if !plain {
                    return;
                }
                let ours = Handshake {
                    reserved: Reserved::NONE,
                    info_hash,
                    peer_id: nt_session::generate_peer_id(),
                };
                let _ = s.write_all(&ours.to_bytes()).await;
                tokio::time::sleep(Duration::from_millis(300)).await;
            });
        }
    });
    (addr, kinds)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn plaintext_only_peer_triggers_fallback_and_is_remembered() {
    let file = data(PIECE * 4, 9);
    let torrent = make_torrent(&file);
    let meta = Metainfo::from_bytes(&torrent).unwrap();
    let (addr, kinds) = plaintext_only_peer(meta.info_hash.wire_id()).await;

    let dir = tempfile::tempdir().unwrap();
    let session = Session::new(config(None, Enabled)).await.unwrap();
    let h = session.add_torrent(meta, dir.path()).unwrap();
    h.add_peers(vec![addr]).await;

    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        {
            let k = kinds.lock().unwrap();
            if k.len() >= 4 {
                // First an MSE attempt, then plaintext only: the address is remembered.
                assert!(!k[0], "{k:?}");
                assert!(k[1..4].iter().all(|p| *p), "{k:?}");
                break;
            }
        }
        assert!(
            Instant::now() < deadline,
            "no reconnects: {:?}",
            kinds.lock()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    h.shutdown().await;
}

// ---- peers that leave the first outgoing connection open -----------------------------------

async fn start_outgoing_mse(
    policy: EncryptionPolicy,
    mse_key_timeout: Duration,
) -> (
    Session,
    TorrentHandle,
    tempfile::TempDir,
    TcpListener,
    TcpStream,
) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = config(None, policy);
    cfg.mse_key_timeout = mse_key_timeout;
    cfg.handshake_timeout = Duration::from_secs(30);
    cfg.reconnect_backoff = Duration::from_secs(60);
    let session = Session::new(cfg).await.unwrap();
    let torrent = make_torrent(&data(PIECE, 9));
    let meta = Metainfo::from_bytes(&torrent).unwrap();
    let h = session.add_torrent(meta, dir.path()).unwrap();
    h.add_peers(vec![listener.local_addr().unwrap()]).await;
    let stream = tokio::time::timeout(Duration::from_secs(5), async {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut key = [0u8; 96];
        stream.read_exact(&mut key).await.unwrap();
        assert!(!key.starts_with(b"\x13BitTorrent protocol"));
        stream
    })
    .await
    .expect("expected an outgoing MSE opener");
    (session, h, dir, listener, stream)
}

fn plaintext_handshake(h: &TorrentHandle) -> [u8; Handshake::LEN] {
    Handshake {
        reserved: Reserved::NONE,
        info_hash: h.info_hash(),
        peer_id: nt_session::generate_peer_id(),
    }
    .to_bytes()
}

async fn complete_plaintext_retry(h: &TorrentHandle, listener: &TcpListener) {
    let (mut stream, _) = listener.accept().await.unwrap();
    let mut bytes = [0u8; Handshake::LEN];
    stream.read_exact(&mut bytes).await.unwrap();
    let outbound = Handshake::decode(&mut BytesMut::from(bytes.as_slice()))
        .unwrap()
        .unwrap();
    assert_eq!(outbound.info_hash, h.info_hash());
    stream.write_all(&plaintext_handshake(h)).await.unwrap();

    let include = DetailInclude {
        peers: true,
        ..DetailInclude::default()
    };
    loop {
        let detail = h.detail(include).await.unwrap();
        if let Some(peer) = detail.peers.first() {
            assert!(peer.outgoing);
            assert!(!peer.encrypted);
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn plaintext_reply_to_mse_triggers_immediate_fallback() {
    let (_session, h, _dir, listener, mut mse) =
        start_outgoing_mse(Enabled, Duration::from_secs(30)).await;
    let reply = plaintext_handshake(&h);
    // One byte at a time: fewer than 20 bytes must not misfire.
    for b in &reply[..19] {
        mse.write_all(&[*b]).await.unwrap();
        mse.flush().await.unwrap();
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    assert!(
        tokio::time::timeout(Duration::from_millis(50), listener.accept())
            .await
            .is_err()
    );
    mse.write_all(&reply[19..]).await.unwrap();
    tokio::time::timeout(
        Duration::from_secs(2),
        complete_plaintext_retry(&h, &listener),
    )
    .await
    .expect("expected a plaintext handshake without waiting for the MSE key timeout");
    h.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn silent_peer_falls_back_after_mse_key_timeout() {
    let (_session, h, _dir, listener, _mse) =
        start_outgoing_mse(Enabled, Duration::from_millis(300)).await;
    // The MSE timer started before we received the opener; allow for that head start.
    assert!(
        tokio::time::timeout(Duration::from_millis(200), listener.accept())
            .await
            .is_err()
    );
    tokio::time::timeout(
        Duration::from_secs(2),
        complete_plaintext_retry(&h, &listener),
    )
    .await
    .expect("expected a plaintext handshake after the MSE key timeout");
    h.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mse_key_starting_with_0x13_still_negotiates_mse() {
    let (_session, h, _dir, _listener, mut mse) =
        start_outgoing_mse(Enabled, Duration::from_secs(30)).await;
    // Exponent 1161 produces an MSE DH public key whose first byte is 0x13.
    let mut exponent = [0u8; 20];
    exponent[18..].copy_from_slice(&1161u16.to_be_bytes());
    let mut key = BytesMut::new();
    Initiator::start(
        Policy::Enabled,
        exponent,
        h.info_hash(),
        &[],
        Bytes::new(),
        Bytes::new(),
        &mut key,
    )
    .unwrap();
    assert_eq!(key[0], 0x13);
    mse.write_all(&key).await.unwrap();

    let mut response = [0u8; 40]; // req1 hash and obfuscated SKEY hash
    tokio::time::timeout(Duration::from_secs(2), mse.read_exact(&mut response))
        .await
        .expect("expected MSE to proceed after receiving the DH key")
        .unwrap();
    h.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn required_encryption_refuses_plaintext_reply_to_mse() {
    let (_session, h, _dir, listener, mut mse) =
        start_outgoing_mse(Required, Duration::from_secs(30)).await;
    mse.write_all(&plaintext_handshake(&h)).await.unwrap();
    expect_closed(&mut mse, Duration::from_secs(2)).await;
    assert!(
        tokio::time::timeout(Duration::from_millis(200), listener.accept())
            .await
            .is_err()
    );
    h.shutdown().await;
}

#[tokio::test]
async fn rejects_zero_mse_key_timeout() {
    let mut cfg = config(None, Enabled);
    cfg.mse_key_timeout = Duration::ZERO;
    let err = Session::new(cfg).await.unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput);
    assert!(err.to_string().contains("mse_key_timeout"));
}

// ---- hostile incoming ------------------------------------------------------------------------

/// Reads until EOF or error; panics if the peer keeps the connection open past `limit`.
async fn expect_closed(s: &mut TcpStream, limit: Duration) {
    let mut sink = [0u8; 4096];
    let r = tokio::time::timeout(limit, async {
        loop {
            match s.read(&mut sink).await {
                Ok(0) | Err(_) => return,
                Ok(_) => {}
            }
        }
    })
    .await;
    assert!(r.is_ok(), "connection still open after {limit:?}");
}

/// Our first MSE message to `info_hash`: the 96-byte key followed by `pad` zero bytes.
fn mse_start(info_hash: Id20, pad: usize) -> (Initiator, Vec<u8>) {
    let mut out = BytesMut::new();
    let init = Initiator::start(
        Policy::Enabled,
        [7u8; 20],
        info_hash,
        &[],
        Bytes::new(),
        Bytes::new(),
        &mut out,
    )
    .unwrap();
    out.extend_from_slice(&vec![0u8; pad]);
    (init, out.to_vec())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn hostile_incoming_is_dropped_and_seeder_keeps_working() {
    let file = data(PIECE * 8, 11);
    let torrent = make_torrent(&file);
    let meta = Metainfo::from_bytes(&torrent).unwrap();
    let ih = meta.info_hash.wire_id();
    let (_s, _h, _d, addr) = seeder(&file, &torrent, Enabled).await;
    let limit = Duration::from_secs(5);

    // Random bytes (more than any handshake needs).
    let mut s = TcpStream::connect(addr).await.unwrap();
    s.write_all(&data(3000, 99)).await.unwrap();
    expect_closed(&mut s, limit).await;

    // A valid key followed by more padding than MSE allows: the sync window is exceeded.
    let (_, bytes) = mse_start(ih, 700);
    let mut s = TcpStream::connect(addr).await.unwrap();
    s.write_all(&bytes).await.unwrap();
    expect_closed(&mut s, limit).await;

    // A key and then silence: bounded by the handshake timeout.
    let (_, bytes) = mse_start(ih, 0);
    let mut s = TcpStream::connect(addr).await.unwrap();
    s.write_all(&bytes).await.unwrap();
    let started = Instant::now();
    expect_closed(&mut s, limit).await;
    assert!(started.elapsed() < Duration::from_secs(4));

    // A correct exchange for an info hash the session does not know.
    let unknown = Id20([0xab; 20]);
    let (mut init, bytes) = mse_start(unknown, 0);
    let mut s = TcpStream::connect(addr).await.unwrap();
    s.write_all(&bytes).await.unwrap();
    let mut inbuf = BytesMut::new();
    let mut out = BytesMut::new();
    loop {
        if s.read_buf(&mut inbuf).await.unwrap() == 0 {
            break;
        }
        if init.feed(&mut inbuf, &mut out).is_ok() && !out.is_empty() {
            s.write_all(&out).await.unwrap();
            out.clear();
        }
    }

    // A truncated plaintext handshake that never completes.
    let mut s = TcpStream::connect(addr).await.unwrap();
    s.write_all(b"\x13BitTorrent protocol").await.unwrap();
    expect_closed(&mut s, limit).await;

    // Still serves a normal download.
    assert!(
        leech(&file, &torrent, Enabled, addr, Duration::from_secs(30))
            .await
            .is_some()
    );
}

/// Many small messages (Have, Request, Piece, extension) interleaved in both directions
/// between three RC4 peers: any keystream desync corrupts a frame or a piece hash.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rc4_swarm_with_many_small_messages_stays_in_sync() {
    let file = data(PIECE * 200 + 77, 11);
    let torrent = make_torrent(&file);
    let (_s, _h, _d, seed_addr) = seeder(&file, &torrent, Required).await;
    let mut leechers = Vec::new();
    for _ in 0..2 {
        let dir = tempfile::tempdir().unwrap();
        let listen: SocketAddr = "127.0.0.1:0".parse().unwrap();
        let session = Session::new(config(Some(listen), Required)).await.unwrap();
        let meta = Metainfo::from_bytes(&torrent).unwrap();
        let h = session.add_torrent(meta, dir.path()).unwrap();
        leechers.push((session, h, dir));
    }
    let addrs: Vec<SocketAddr> = leechers
        .iter()
        .map(|(s, _, _)| s.local_addr().unwrap())
        .collect();
    for (i, (_, h, _)) in leechers.iter().enumerate() {
        h.add_peers(vec![seed_addr, addrs[1 - i]]).await;
    }
    for (_, h, dir) in &mut leechers {
        let st = tokio::time::timeout(Duration::from_secs(60), h.wait_complete())
            .await
            .unwrap();
        assert_eq!(st.state, TorrentState::Seeding, "{st:?}");
        assert_eq!(st.hash_failures, 0);
        assert_eq!(std::fs::read(dir.path().join("enc.bin")).unwrap(), file);
        assert_eq!(st.peers_plaintext, 0);
    }
}
