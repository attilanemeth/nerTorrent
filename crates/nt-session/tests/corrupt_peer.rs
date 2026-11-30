//! A piece that fails its hash with a single contributing peer logs one WARN naming the piece,
//! the peer and the ban.

#![allow(clippy::unwrap_used)]

use std::io;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use nt_bencode::OwnedValue;
use nt_metainfo::Metainfo;
use nt_session::{EncryptionPolicy, Session, SessionConfig};
use nt_wire::{Handshake, Reserved};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

const PIECE: usize = 32 * 1024;

#[derive(Clone, Default)]
struct Log(Arc<Mutex<Vec<u8>>>);

impl io::Write for Log {
    fn write(&mut self, b: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(b);
        Ok(b.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for Log {
    type Writer = Log;
    fn make_writer(&'a self) -> Log {
        self.clone()
    }
}

/// Seeds one piece of 0xAA bytes that does not match the torrent's hash.
async fn corrupt_seeder(info_hash: nt_core::Id20) -> std::net::SocketAddr {
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let Ok((mut s, _)) = l.accept().await else {
                return;
            };
            tokio::spawn(async move {
                let mut hs = [0u8; Handshake::LEN];
                if s.read_exact(&mut hs).await.is_err() {
                    return;
                }
                let ours = Handshake {
                    reserved: Reserved::NONE,
                    info_hash,
                    peer_id: nt_session::generate_peer_id(),
                };
                let mut out = ours.to_bytes().to_vec();
                out.extend_from_slice(&[0, 0, 0, 2, 5, 0x80]); // bitfield: piece 0
                out.extend_from_slice(&[0, 0, 0, 1, 1]); // unchoke
                if s.write_all(&out).await.is_err() {
                    return;
                }
                loop {
                    let mut len = [0u8; 4];
                    if s.read_exact(&mut len).await.is_err() {
                        return;
                    }
                    let mut body = vec![0u8; u32::from_be_bytes(len) as usize];
                    if s.read_exact(&mut body).await.is_err() {
                        return;
                    }
                    if body.first() == Some(&6) && body.len() == 13 {
                        let n = u32::from_be_bytes(body[9..13].try_into().unwrap());
                        let mut f = Vec::new();
                        f.extend_from_slice(&(9 + n).to_be_bytes());
                        f.push(7);
                        f.extend_from_slice(&body[1..9]);
                        f.extend(std::iter::repeat_n(0xAA, n as usize));
                        if s.write_all(&f).await.is_err() {
                            return;
                        }
                    }
                }
            });
        }
    });
    addr
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn corrupt_single_source_piece_warns_with_peer_and_ban() {
    let log = Log::default();
    tracing::subscriber::set_global_default(
        tracing_subscriber::fmt()
            .with_writer(log.clone())
            .with_ansi(false)
            .with_max_level(tracing::Level::WARN)
            .finish(),
    )
    .unwrap();

    let good = vec![7u8; PIECE];
    let info = OwnedValue::dict()
        .with("length", PIECE as i64)
        .with("name", "c.bin")
        .with("piece length", PIECE as i64)
        .with("pieces", nt_hash::sha1(&good).0.to_vec());
    let torrent = OwnedValue::dict().with("info", info).to_bytes();
    let meta = Metainfo::from_bytes(&torrent).unwrap();
    let addr = corrupt_seeder(meta.info_hash.wire_id()).await;

    let dir = tempfile::tempdir().unwrap();
    let session = Session::new(SessionConfig {
        listen_addr: None,
        enable_trackers: false,
        enable_dht: false,
        enable_portmap: false,
        encryption: EncryptionPolicy::Disabled,
        queue: nt_session::queue::QueueConfig::unlimited(),
        ..SessionConfig::default()
    })
    .await
    .unwrap();
    let h = session.add_torrent(meta, dir.path()).unwrap();
    h.add_peers(vec![addr]).await;

    let text = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let t = String::from_utf8_lossy(&log.0.lock().unwrap()).into_owned();
            if t.contains("piece failed hash check") {
                return t;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    let line = text
        .lines()
        .find(|l| l.contains("piece failed hash check"))
        .unwrap();
    assert!(line.contains("WARN"), "{line}");
    assert!(line.contains("piece=0"), "{line}");
    assert!(line.contains(&addr.to_string()), "{line}");
    assert!(line.contains("banned=true"), "{line}");
    h.shutdown().await;
}
