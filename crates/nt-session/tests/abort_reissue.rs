//! After a peer chokes us, the blocks it owed are re-requested as soon as it unchokes (or
//! another peer can serve them), not after the empty-reply back-off of the request loop.

#![allow(clippy::unwrap_used)]

use std::time::{Duration, Instant};

use bytes::BytesMut;
use nt_bencode::OwnedValue;
use nt_core::{BlockRef, Id20};
use nt_metainfo::Metainfo;
use nt_session::{EncryptionPolicy, Session, SessionConfig, TorrentState, UtpPolicy};
use nt_wire::{Decoder, Handshake, Message, Reserved, encode};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

const PIECE: usize = 16 * 1024;

struct Fake {
    s: TcpStream,
    buf: BytesMut,
    dec: Decoder,
}

impl Fake {
    async fn next(&mut self) -> Message {
        loop {
            if let Some(m) = self.dec.decode(&mut self.buf).unwrap() {
                return m;
            }
            let n = self.s.read_buf(&mut self.buf).await.unwrap();
            assert!(n > 0, "closed");
        }
    }

    async fn request(&mut self) -> BlockRef {
        loop {
            if let Message::Request(b) = self.next().await {
                return b;
            }
        }
    }

    async fn send(&mut self, msgs: &[Message]) {
        let mut out = BytesMut::new();
        for m in msgs {
            encode(m, &mut out);
        }
        self.s.write_all(&out).await.unwrap();
    }
}

async fn connect(addr: std::net::SocketAddr, meta: &Metainfo, tag: u8) -> Fake {
    let mut s = TcpStream::connect(addr).await.unwrap();
    let mut id = [b'-'; 20];
    id[1] = tag;
    let hs = Handshake {
        reserved: Reserved::NONE.with_fast_extension(true),
        info_hash: meta.info_hash.wire_id(),
        peer_id: Id20(id),
    };
    s.write_all(&hs.to_bytes()).await.unwrap();
    let mut f = Fake {
        s,
        buf: BytesMut::new(),
        dec: Decoder::for_pieces(meta.num_pieces()),
    };
    while Handshake::decode(&mut f.buf).unwrap().is_none() {
        let n = f.s.read_buf(&mut f.buf).await.unwrap();
        assert!(n > 0);
    }
    f
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn choked_blocks_are_reissued_without_the_one_second_backoff() {
    let data = vec![7u8; PIECE];
    let info = OwnedValue::dict()
        .with("name", "ar.bin")
        .with("length", PIECE as i64)
        .with("piece length", PIECE as i64)
        .with("pieces", nt_hash::sha1(&data).0.to_vec());
    let meta = Metainfo::from_bytes(&OwnedValue::dict().with("info", info).to_bytes()).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let session = Session::new(SessionConfig {
        listen_addr: Some("127.0.0.1:0".parse().unwrap()),
        enable_trackers: false,
        enable_dht: false,
        enable_pex: false,
        enable_portmap: false,
        encryption: EncryptionPolicy::Disabled,
        utp: UtpPolicy::Disabled,
        queue: nt_session::queue::QueueConfig::unlimited(),
        ..SessionConfig::default()
    })
    .await
    .unwrap();
    let addr = session.local_addr().unwrap();
    let mut h = session.add_torrent(meta.clone(), dir.path()).unwrap();
    while h.stats().state == TorrentState::Checking {
        assert!(h.changed().await);
    }

    let mut a = connect(addr, &meta, b'a').await;
    a.send(&[Message::HaveAll, Message::Unchoke]).await;
    let first = tokio::time::timeout(Duration::from_secs(10), a.request())
        .await
        .unwrap();
    // The refill after this request found nothing left (the peer holds the only block), so
    // the request loop is in its empty-reply back-off now.
    tokio::time::sleep(Duration::from_millis(200)).await;
    let start = Instant::now();
    a.send(&[Message::Choke, Message::Unchoke]).await;
    let again = tokio::time::timeout(Duration::from_secs(5), a.request())
        .await
        .unwrap();
    assert_eq!(again, first);
    assert!(
        start.elapsed() < Duration::from_millis(500),
        "reissue took {:?}",
        start.elapsed()
    );
    session.shutdown().await;
}
