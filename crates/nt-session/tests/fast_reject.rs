//! BEP 6: every upload request we accepted gets exactly one answer, a `piece` or a
//! `reject request`, even when a choke drops queued requests and reads still in flight.

#![allow(clippy::unwrap_used)]

use std::collections::HashMap;
use std::time::Duration;

use bytes::BytesMut;
use nt_bencode::OwnedValue;
use nt_core::{BlockRef, PieceIndex};
use nt_metainfo::Metainfo;
use nt_session::{EncryptionPolicy, Session, SessionConfig, TorrentState};
use nt_wire::{Decoder, Handshake, Message, Reserved, encode};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

const PIECE: usize = 32 * 1024;
const BLOCK: u32 = 16 * 1024;

struct Peer0 {
    session: Session,
    s: TcpStream,
    buf: BytesMut,
    dec: Decoder,
    _dir: tempfile::TempDir,
}

async fn unchoked_seed_peer() -> Peer0 {
    let payload: Vec<u8> = (0..PIECE * 32).map(|i| (i * 31 % 251) as u8).collect();
    let pieces: Vec<u8> = payload
        .chunks(PIECE)
        .flat_map(|c| nt_hash::sha1(c).0)
        .collect();
    let info = OwnedValue::dict()
        .with("length", payload.len() as i64)
        .with("name", "fr.bin")
        .with("piece length", PIECE as i64)
        .with("pieces", pieces);
    let bytes = OwnedValue::dict().with("info", info).to_bytes();
    let meta = Metainfo::from_bytes(&bytes).unwrap();

    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("fr.bin"), &payload).unwrap();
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
    // Handshake, then wait for the unchoke.
    let mut got_hs = false;
    let mut unchoked = false;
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
    Peer0 {
        session,
        s,
        buf,
        dec,
        _dir: dir,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn choke_rejects_every_dropped_request_exactly_once() {
    let Peer0 {
        session,
        mut s,
        mut buf,
        dec,
        _dir,
    } = unchoked_seed_peer().await;

    // Many requests and a NotInterested right behind them: the torrent chokes us while
    // requests are queued and reads are in flight.
    let reqs: Vec<BlockRef> = (0..64u32)
        .map(|i| BlockRef {
            piece: PieceIndex(i / 2),
            offset: (i % 2) * BLOCK,
            len: BLOCK,
        })
        .collect();
    let mut out = BytesMut::new();
    for r in &reqs {
        encode(&Message::Request(*r), &mut out);
    }
    encode(&Message::NotInterested, &mut out);
    s.write_all(&out).await.unwrap();

    let mut answers: HashMap<BlockRef, (u32, u32)> = HashMap::new(); // (pieces, rejects)
    let mut choked = false;
    loop {
        while let Some(m) = dec.decode(&mut buf).unwrap() {
            match m {
                Message::Piece {
                    piece,
                    offset,
                    data,
                } => {
                    let b = BlockRef {
                        piece,
                        offset,
                        len: data.len() as u32,
                    };
                    answers.entry(b).or_default().0 += 1;
                }
                Message::RejectRequest(b) => answers.entry(b).or_default().1 += 1,
                Message::Choke => choked = true,
                _ => {}
            }
        }
        match tokio::time::timeout(Duration::from_millis(1500), s.read_buf(&mut buf)).await {
            Ok(Ok(n)) if n > 0 => {}
            _ => break,
        }
    }
    assert!(
        choked,
        "the seeder should have choked a not-interested peer"
    );
    for r in &reqs {
        let (p, j) = answers.get(r).copied().unwrap_or((0, 0));
        assert_eq!(p + j, 1, "{r:?}: {p} pieces, {j} rejects");
    }
    session.shutdown().await;
}

/// Interleaved requests of many pieces (batched per piece by the seeder), some of them
/// cancelled right behind, then a choke: each request is answered at most once, and every
/// non-cancelled request exactly once (a piece or a reject).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn batched_reads_with_cancel_and_choke_answer_each_request_once() {
    let Peer0 {
        session,
        mut s,
        mut buf,
        dec,
        _dir,
    } = unchoked_seed_peer().await;

    let reqs: Vec<BlockRef> = (0..64u32)
        .map(|i| BlockRef {
            piece: PieceIndex(i % 4),
            offset: ((i / 4) % 2) * BLOCK,
            len: BLOCK,
        })
        .collect();
    // Duplicates of the same block are distinct requests; keep them unique here.
    let reqs: Vec<BlockRef> = {
        let mut seen = std::collections::HashSet::new();
        reqs.into_iter().filter(|r| seen.insert(*r)).collect()
    };
    let cancelled: Vec<BlockRef> = reqs.iter().copied().step_by(3).collect();
    let mut out = BytesMut::new();
    for r in &reqs {
        encode(&Message::Request(*r), &mut out);
    }
    for r in &cancelled {
        encode(&Message::Cancel(*r), &mut out);
    }
    encode(&Message::NotInterested, &mut out);
    s.write_all(&out).await.unwrap();

    let mut answers: HashMap<BlockRef, (u32, u32)> = HashMap::new();
    loop {
        while let Some(m) = dec.decode(&mut buf).unwrap() {
            match m {
                Message::Piece {
                    piece,
                    offset,
                    data,
                } => {
                    let b = BlockRef {
                        piece,
                        offset,
                        len: data.len() as u32,
                    };
                    answers.entry(b).or_default().0 += 1;
                }
                Message::RejectRequest(b) => answers.entry(b).or_default().1 += 1,
                _ => {}
            }
        }
        match tokio::time::timeout(Duration::from_millis(1500), s.read_buf(&mut buf)).await {
            Ok(Ok(n)) if n > 0 => {}
            _ => break,
        }
    }
    for r in &reqs {
        let (p, j) = answers.get(r).copied().unwrap_or((0, 0));
        if cancelled.contains(r) {
            assert!(p + j <= 1, "{r:?} (cancelled): {p} pieces, {j} rejects");
        } else {
            assert_eq!(p + j, 1, "{r:?}: {p} pieces, {j} rejects");
        }
    }
    session.shutdown().await;
}
