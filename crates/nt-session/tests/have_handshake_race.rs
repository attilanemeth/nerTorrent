//! A piece verified while a peer is still in its handshake must reach that peer: its task took
//! the bitfield snapshot when it was spawned, so only a HAVE (or a later snapshot) can carry
//! the piece. The remote here is a scripted raw peer that holds its handshake reply back until
//! the session has verified every piece.

#![allow(clippy::unwrap_used)]

mod common;

use std::collections::HashSet;
use std::time::Duration;

use bytes::BytesMut;
use common::{IO_TIMEOUT, wait_for_stats};
use nt_bencode::OwnedValue;
use nt_core::Bitfield;
use nt_metainfo::Metainfo;
use nt_session::{EncryptionPolicy, Session, SessionConfig, TorrentState, UtpPolicy};
use nt_wire::{Decoder, Handshake, Message, Reserved};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

const PIECE: usize = 32 * 1024;
const PIECES: u32 = 8;

fn config(listen: bool) -> SessionConfig {
    SessionConfig {
        listen_addr: listen.then(|| "127.0.0.1:0".parse().unwrap()),
        enable_trackers: false,
        enable_dht: false,
        enable_pex: false,
        enable_lsd: false,
        enable_portmap: false,
        encryption: EncryptionPolicy::Disabled,
        utp: UtpPolicy::Disabled,
        queue: nt_session::queue::QueueConfig::unlimited(),
        ..SessionConfig::default()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn piece_verified_during_handshake_reaches_the_peer() {
    let payload: Vec<u8> = (0..PIECE * PIECES as usize)
        .map(|i| (i.wrapping_mul(31) % 251) as u8)
        .collect();
    let pieces: Vec<u8> = payload
        .chunks(PIECE)
        .flat_map(|c| nt_hash::sha1(c).0)
        .collect();
    let info = OwnedValue::dict()
        .with("length", payload.len() as i64)
        .with("name", "race.bin")
        .with("piece length", PIECE as i64)
        .with("pieces", pieces);
    let meta = Metainfo::from_bytes(&OwnedValue::dict().with("info", info).to_bytes()).unwrap();

    // The source: a complete seeder.
    let src_dir = tempfile::tempdir().unwrap();
    std::fs::write(src_dir.path().join("race.bin"), &payload).unwrap();
    let source = Session::new(config(true)).await.unwrap();
    let source_addr = source.local_addr().unwrap();
    let mut sh = source.add_torrent(meta.clone(), src_dir.path()).unwrap();
    let st = tokio::time::timeout(IO_TIMEOUT, sh.wait_active_seeding())
        .await
        .unwrap();
    assert_eq!(st.state, TorrentState::Seeding);

    // The session under test dials the scripted peer first; the scripted peer accepts the
    // connection and reads the session's handshake, but does not answer yet.
    let raw = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let raw_addr = raw.local_addr().unwrap();
    let leech_dir = tempfile::tempdir().unwrap();
    let leech = Session::new(config(false)).await.unwrap();
    let lh = leech.add_torrent(meta.clone(), leech_dir.path()).unwrap();
    lh.add_peers(vec![raw_addr]).await;
    let (mut sock, _) = tokio::time::timeout(Duration::from_secs(30), raw.accept())
        .await
        .unwrap()
        .unwrap();
    let mut buf = BytesMut::new();
    while Handshake::decode(&mut buf).unwrap().is_none() {
        assert_ne!(sock.read_buf(&mut buf).await.unwrap(), 0);
    }

    // While that peer is held in its handshake, the session downloads and verifies everything.
    lh.add_peers(vec![source_addr]).await;
    wait_for_stats(&lh, IO_TIMEOUT, "all pieces verified", |s| {
        s.pieces_have == PIECES
    })
    .await;

    // Release the handshake (with the Fast Extension, so HaveNone / HaveAll are possible).
    let hs = Handshake {
        reserved: Reserved::NONE.with_fast_extension(true),
        info_hash: meta.info_hash.wire_id(),
        peer_id: nt_session::generate_peer_id(),
    };
    sock.write_all(&hs.to_bytes()).await.unwrap();

    // Whatever arrives (bitfield, HaveAll, HaveNone then HAVEs) must add up to every piece.
    let dec = Decoder::for_pieces(PIECES);
    let mut known = HashSet::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    while known.len() < PIECES as usize && tokio::time::Instant::now() < deadline {
        while let Some(m) = dec.decode(&mut buf).unwrap() {
            match m {
                Message::HaveAll => known.extend(0..PIECES),
                Message::Bitfield(b) => {
                    let bf = Bitfield::from_bytes(&b, PIECES).unwrap();
                    known.extend((0..PIECES).filter(|&i| bf.get(i)));
                }
                Message::Have(p) => {
                    known.insert(p.0);
                }
                _ => {}
            }
        }
        if known.len() < PIECES as usize {
            let _ = tokio::time::timeout(Duration::from_millis(200), sock.read_buf(&mut buf)).await;
        }
    }
    assert_eq!(
        known.len(),
        PIECES as usize,
        "peer learned only {known:?} of {PIECES} pieces"
    );
}
