//! BEP 6 Allowed Fast: a seeder that never unchokes still serves its Allowed Fast set, and a
//! leecher choked by such a seeder downloads exactly those pieces.

#![allow(clippy::unwrap_used)]

use std::collections::HashSet;
use std::net::{IpAddr, Ipv4Addr};
use std::time::Duration;

use bytes::BytesMut;
use nt_bencode::OwnedValue;
use nt_core::{BlockRef, PieceIndex};
use nt_metainfo::Metainfo;
use nt_session::{EncryptionPolicy, Session, SessionConfig, TorrentState};
use nt_wire::fast::allowed_fast_set;
use nt_wire::{Decoder, Handshake, Message, Reserved, encode};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

const PIECE: usize = 32 * 1024;
const PIECES: usize = 64;
const BLOCK: u32 = 16 * 1024;

fn payload() -> Vec<u8> {
    (0..PIECE * PIECES)
        .map(|i| (i.wrapping_mul(31) % 251) as u8)
        .collect()
}

fn torrent(payload: &[u8]) -> Metainfo {
    let pieces: Vec<u8> = payload
        .chunks(PIECE)
        .flat_map(|c| nt_hash::sha1(c).0)
        .collect();
    let info = OwnedValue::dict()
        .with("length", payload.len() as i64)
        .with("name", "fa.bin")
        .with("piece length", PIECE as i64)
        .with("pieces", pieces);
    Metainfo::from_bytes(&OwnedValue::dict().with("info", info).to_bytes()).unwrap()
}

/// A seeding session that gives nobody an upload slot.
async fn choking_seeder(meta: &Metainfo, payload: &[u8]) -> (Session, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("fa.bin"), payload).unwrap();
    let session = Session::new(SessionConfig {
        listen_addr: Some("127.0.0.1:0".parse().unwrap()),
        enable_trackers: false,
        enable_dht: false,
        enable_pex: false,
        enable_portmap: false,
        encryption: EncryptionPolicy::Disabled,
        upload_slots: 0,
        queue: nt_session::queue::QueueConfig::unlimited(),
        ..SessionConfig::default()
    })
    .await
    .unwrap();
    let mut h = session.add_torrent(meta.clone(), dir.path()).unwrap();
    let st = tokio::time::timeout(Duration::from_secs(30), h.wait_active_seeding())
        .await
        .expect("seeder never became active");
    assert_eq!(st.state, TorrentState::Seeding);
    (session, dir)
}

fn expected_set(meta: &Metainfo) -> HashSet<u32> {
    allowed_fast_set(
        IpAddr::V4(Ipv4Addr::LOCALHOST),
        meta.info_hash.wire_id(),
        PIECES as u32,
        10,
    )
    .into_iter()
    .map(|p| p.0)
    .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn choked_peer_gets_only_allowed_fast_pieces() {
    let payload = payload();
    let meta = torrent(&payload);
    let (session, _dir) = choking_seeder(&meta, &payload).await;
    let addr = session.local_addr().unwrap();
    let allowed = expected_set(&meta);
    assert_eq!(allowed.len(), 10);

    let mut s = TcpStream::connect(addr).await.unwrap();
    let hs = Handshake {
        reserved: Reserved::NONE.with_fast_extension(true),
        info_hash: meta.info_hash.wire_id(),
        peer_id: nt_session::generate_peer_id(),
    };
    let mut out = BytesMut::new();
    out.extend_from_slice(&hs.to_bytes());
    // Both sides negotiate the fast extension, so the first message is a HAVE ALL/NONE.
    encode(&Message::HaveNone, &mut out);
    encode(&Message::Interested, &mut out);
    s.write_all(&out).await.unwrap();

    let mut buf = BytesMut::new();
    let dec = Decoder::default();
    let mut got_hs = false;
    let mut advertised = HashSet::new();
    let mut unchoked = false;
    let mut idle = 0;
    let mut rounds = 0;
    // The advertisement comes with the connection start; wait until it is complete and the
    // connection has been quiet (generous bound: the machine may be loaded).
    while (idle < 2 || advertised.len() < 10) && rounds < 100 {
        rounds += 1;
        if !got_hs && Handshake::decode(&mut buf).unwrap().is_some() {
            got_hs = true;
        }
        while got_hs && let Some(m) = dec.decode(&mut buf).unwrap() {
            match m {
                Message::AllowedFast(p) => {
                    advertised.insert(p.0);
                }
                Message::Unchoke => unchoked = true,
                _ => {}
            }
        }
        match tokio::time::timeout(Duration::from_millis(400), s.read_buf(&mut buf)).await {
            Ok(Ok(n)) => assert!(n > 0, "closed"),
            _ => idle += 1,
        }
    }
    assert!(!unchoked, "the seeder has no upload slots");
    assert_eq!(advertised, allowed);

    // One allowed and one other piece, requested while choked.
    let ok_piece = *allowed.iter().min().unwrap();
    let other = (0..PIECES as u32).find(|p| !allowed.contains(p)).unwrap();
    let ok = BlockRef {
        piece: PieceIndex(ok_piece),
        offset: BLOCK,
        len: BLOCK,
    };
    let no = BlockRef {
        piece: PieceIndex(other),
        offset: 0,
        len: BLOCK,
    };
    let mut out = BytesMut::new();
    encode(&Message::Request(no), &mut out);
    encode(&Message::Request(ok), &mut out);
    s.write_all(&out).await.unwrap();

    let (mut piece_data, mut rejected) = (None, false);
    while piece_data.is_none() || !rejected {
        while let Some(m) = dec.decode(&mut buf).unwrap() {
            match m {
                Message::Piece {
                    piece,
                    offset,
                    data,
                } => {
                    assert_eq!((piece, offset), (ok.piece, ok.offset));
                    piece_data = Some(data);
                }
                Message::RejectRequest(b) => {
                    assert_eq!(b, no, "only the non-allowed request is rejected");
                    rejected = true;
                }
                Message::Unchoke => panic!("unexpected unchoke"),
                _ => {}
            }
        }
        if piece_data.is_none() || !rejected {
            let n = tokio::time::timeout(Duration::from_secs(10), s.read_buf(&mut buf))
                .await
                .unwrap()
                .unwrap();
            assert!(n > 0, "closed");
        }
    }
    let at = ok_piece as usize * PIECE + BLOCK as usize;
    assert_eq!(&piece_data.unwrap()[..], &payload[at..at + BLOCK as usize]);
    session.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn choked_leecher_downloads_exactly_the_allowed_pieces() {
    let payload = payload();
    let meta = torrent(&payload);
    let (seed, _seed_dir) = choking_seeder(&meta, &payload).await;
    let seed_addr = seed.local_addr().unwrap();
    let allowed = expected_set(&meta);

    let dir = tempfile::tempdir().unwrap();
    let leech = Session::new(SessionConfig {
        listen_addr: None,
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
    let h = leech.add_torrent(meta.clone(), dir.path()).unwrap();
    h.add_peers(vec![seed_addr]).await;

    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    while h.stats().pieces_have < allowed.len() as u32 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "allowed pieces not downloaded: {}",
            h.stats().pieces_have
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    // Nothing else may arrive: the seeder keeps us choked.
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(h.stats().pieces_have, allowed.len() as u32);

    // The verified pieces are exactly the allowed ones.
    assert!(!dir.path().join("fa.bin").exists());
    let got = std::fs::read(dir.path().join("fa.bin.part")).unwrap();
    for p in 0..PIECES {
        let r = p * PIECE..(p + 1) * PIECE;
        if allowed.contains(&(p as u32)) {
            assert_eq!(got[r.clone()], payload[r], "piece {p}");
        } else {
            assert!(
                got.len() < r.end || got[r].iter().all(|b| *b == 0),
                "piece {p}"
            );
        }
    }
    leech.shutdown().await;
    seed.shutdown().await;
}

/// A choked peer that keeps re-requesting an allowed block is served at most the per-connection
/// cap (its set twice: 2 × 10 pieces) and every request past it is rejected, not left hanging.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn choked_peer_allowed_fast_serving_is_capped() {
    let payload = payload();
    let meta = torrent(&payload);
    let (session, _dir) = choking_seeder(&meta, &payload).await;
    let addr = session.local_addr().unwrap();
    let allowed = expected_set(&meta);

    let mut s = TcpStream::connect(addr).await.unwrap();
    let hs = Handshake {
        reserved: Reserved::NONE.with_fast_extension(true),
        info_hash: meta.info_hash.wire_id(),
        peer_id: nt_session::generate_peer_id(),
    };
    let mut out = BytesMut::new();
    out.extend_from_slice(&hs.to_bytes());
    // Both sides negotiate the fast extension, so the first message is a HAVE ALL/NONE.
    encode(&Message::HaveNone, &mut out);
    encode(&Message::Interested, &mut out);
    s.write_all(&out).await.unwrap();

    let mut buf = BytesMut::new();
    let dec = Decoder::default();
    let mut got_hs = false;
    let mut advertised = HashSet::new();
    while advertised.len() < 10 {
        if !got_hs && Handshake::decode(&mut buf).unwrap().is_some() {
            got_hs = true;
        }
        while got_hs && let Some(m) = dec.decode(&mut buf).unwrap() {
            if let Message::AllowedFast(p) = m {
                advertised.insert(p.0);
            }
        }
        if advertised.len() < 10 {
            let n = tokio::time::timeout(Duration::from_secs(20), s.read_buf(&mut buf))
                .await
                .unwrap()
                .unwrap();
            assert!(n > 0, "closed");
        }
    }
    assert_eq!(advertised, allowed);

    // The cap in blocks: 2 × 10 pieces of PIECE bytes.
    let cap_blocks = 2 * 10 * PIECE / BLOCK as usize;
    let total = cap_blocks + 10;
    let b = BlockRef {
        piece: PieceIndex(*allowed.iter().min().unwrap()),
        offset: 0,
        len: BLOCK,
    };
    let (mut served, mut rejected) = (0, 0);
    // In batches below the incoming request queue limit.
    for _ in 0..total / 10 {
        let mut out = BytesMut::new();
        for _ in 0..10 {
            encode(&Message::Request(b), &mut out);
        }
        s.write_all(&out).await.unwrap();
        let target = served + rejected + 10;
        while served + rejected < target {
            while let Some(m) = dec.decode(&mut buf).unwrap() {
                match m {
                    Message::Piece { piece, offset, .. } => {
                        assert_eq!((piece, offset), (b.piece, b.offset));
                        served += 1;
                    }
                    Message::RejectRequest(r) => {
                        assert_eq!(r, b);
                        rejected += 1;
                    }
                    Message::Unchoke => panic!("unexpected unchoke"),
                    _ => {}
                }
            }
            if served + rejected < target {
                let n = tokio::time::timeout(Duration::from_secs(20), s.read_buf(&mut buf))
                    .await
                    .unwrap()
                    .unwrap();
                assert!(n > 0, "closed");
            }
        }
    }
    assert_eq!((served, rejected), (cap_blocks, total - cap_blocks));
    session.shutdown().await;
}
