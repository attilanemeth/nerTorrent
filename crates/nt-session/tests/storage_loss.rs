//! An upload that finds the piece's data gone (file truncated) stops the torrent with a file
//! error (as libtorrent does); the user rechecks or removes it.

#![allow(clippy::unwrap_used)]

use std::time::{Duration, Instant};

use bytes::BytesMut;
use nt_bencode::OwnedValue;
use nt_core::{BlockRef, PieceIndex};
use nt_metainfo::Metainfo;
use nt_session::{EncryptionPolicy, Session, SessionConfig, TorrentState};
use nt_wire::{Decoder, Handshake, Message, Reserved, encode};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

const PIECE: usize = 32 * 1024;
const PIECES: usize = 16;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_missing_file_under_an_upload_stops_the_torrent_with_a_file_error() {
    let payload: Vec<u8> = (0..PIECE * PIECES).map(|i| (i * 31 % 251) as u8).collect();
    let pieces: Vec<u8> = payload
        .chunks(PIECE)
        .flat_map(|c| nt_hash::sha1(c).0)
        .collect();
    let info = OwnedValue::dict()
        .with("length", payload.len() as i64)
        .with("name", "sl.bin")
        .with("piece length", PIECE as i64)
        .with("pieces", pieces);
    let bytes = OwnedValue::dict().with("info", info).to_bytes();
    let meta = Metainfo::from_bytes(&bytes).unwrap();

    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("sl.bin");
    std::fs::write(&file, &payload).unwrap();
    let session = Session::new(SessionConfig {
        listen_addr: Some("127.0.0.1:0".parse().unwrap()),
        enable_trackers: false,
        enable_dht: false,
        enable_pex: false,
        enable_portmap: false,
        encryption: EncryptionPolicy::Disabled,
        queue: nt_session::queue::QueueConfig::unlimited(),
        ..SessionConfig::default()
    })
    .await
    .unwrap();
    let addr = session.local_addr().unwrap();
    let mut h = session.add_torrent(meta.clone(), dir.path()).unwrap();
    let st = tokio::time::timeout(Duration::from_secs(30), h.wait_active_seeding())
        .await
        .unwrap();
    assert_eq!(st.state, TorrentState::Seeding);

    let mut s = TcpStream::connect(addr).await.unwrap();
    let hs = Handshake {
        reserved: Reserved::NONE.with_fast_extension(true),
        info_hash: meta.info_hash.wire_id(),
        peer_id: nt_session::generate_peer_id(),
    };
    let mut out = BytesMut::new();
    out.extend_from_slice(&hs.to_bytes());
    encode(&Message::Interested, &mut out);
    s.write_all(&out).await.unwrap();
    let mut buf = BytesMut::new();
    let dec = Decoder::default();
    let (mut got_hs, mut unchoked) = (false, false);
    while !unchoked {
        if !got_hs && Handshake::decode(&mut buf).unwrap().is_some() {
            got_hs = true;
        }
        while got_hs && let Some(m) = dec.decode(&mut buf).unwrap() {
            unchoked |= matches!(m, Message::Unchoke);
        }
        if !unchoked {
            let n = tokio::time::timeout(Duration::from_secs(10), s.read_buf(&mut buf))
                .await
                .unwrap()
                .unwrap();
            assert!(n > 0, "closed before unchoke");
        }
    }

    // The data disappears under the running seeder, then a peer asks for it.
    std::fs::OpenOptions::new()
        .write(true)
        .open(&file)
        .unwrap()
        .set_len(0)
        .unwrap();
    let mut out = BytesMut::new();
    encode(
        &Message::Request(BlockRef {
            piece: PieceIndex(3),
            offset: 0,
            len: 16 * 1024,
        }),
        &mut out,
    );
    s.write_all(&out).await.unwrap();

    // The torrent stops with a file error naming the file.
    let t0 = Instant::now();
    loop {
        let st = h.stats();
        if st.state == TorrentState::Error {
            let msg = st.error.unwrap_or_default();
            assert!(
                msg.contains("sl.bin"),
                "error does not name the file: {msg}"
            );
            break;
        }
        assert!(
            t0.elapsed() < Duration::from_secs(30),
            "still claims {:?} with {} pieces",
            st.state,
            st.pieces_have
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    // A recheck clears the file error: the truncated file has no pieces left, so the torrent
    // goes back to downloading instead of staying stopped.
    h.recheck().await.unwrap();
    let t0 = Instant::now();
    loop {
        let st = h.stats();
        if st.state == TorrentState::Downloading {
            assert_eq!(st.pieces_have, 0, "{st:?}");
            assert!(st.error.is_none(), "{st:?}");
            break;
        }
        assert!(
            t0.elapsed() < Duration::from_secs(30),
            "recheck did not clear the file error: {:?} {:?}",
            st.state,
            st.error
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}
