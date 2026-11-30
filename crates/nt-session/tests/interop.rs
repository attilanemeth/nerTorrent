//! Opt-in loopback interoperability with foreign clients.

#![forbid(unsafe_code)]

use std::env;
use std::error::Error;
use std::fs;
use std::future;
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
use std::path::Path;
use std::process::Command;

use nt_metainfo::Metainfo;
use nt_session::{Session, SessionConfig, TorrentState};

#[test]
#[ignore = "maintainer-only loopback interop; requires NT_INTEROP=1 and foreign clients"]
fn interop() -> Result<(), Box<dyn Error>> {
    if env::var("NT_INTEROP").as_deref() != Ok("1")
        || env::var_os("CI").is_some()
        || env::var_os("GITHUB_ACTIONS").is_some()
    {
        return Ok(());
    }

    if let Some(path) = env::var_os("NT_INTEROP_PEER_TORRENT") {
        return run_peer(Path::new(&path));
    }

    let script = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../scripts/interop/run.sh");
    let status = Command::new(script)
        .env("NT_INTEROP_TEST_EXE", env::current_exe()?)
        .status()?;
    if !status.success() {
        return Err(format!("interop harness exited with {status}").into());
    }
    Ok(())
}

fn run_peer(path: &Path) -> Result<(), Box<dyn Error>> {
    let save_dir = env::var_os("NT_INTEROP_PEER_DIR").ok_or("missing save directory")?;
    let peer = match env::var("NT_INTEROP_PEER_ADDR") {
        Ok(address) => {
            let address: SocketAddrV4 = address.parse()?;
            if *address.ip() != Ipv4Addr::LOCALHOST || address.port() == 0 {
                return Err("interop peer must be 127.0.0.1 with a nonzero port".into());
            }
            Some(SocketAddr::V4(address))
        }
        Err(env::VarError::NotPresent) => None,
        Err(error) => return Err(error.into()),
    };
    let meta = Metainfo::from_bytes(&fs::read(path)?)?;
    if !meta.private || !meta.trackers.is_empty() {
        return Err("interop requires a private, trackerless torrent".into());
    }

    let config = SessionConfig {
        listen_addr: peer
            .is_none()
            .then(|| SocketAddr::from((Ipv4Addr::LOCALHOST, 0))),
        enable_trackers: false,
        enable_dht: false,
        queue: nt_session::queue::QueueConfig::unlimited(),
        ..SessionConfig::default()
    };
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()?
        .block_on(async {
            let session = Session::new(config).await?;
            let mut torrent = session.add_torrent(meta, Path::new(&save_dir))?;
            if let Some(peer) = peer {
                torrent.add_peers(vec![peer]).await;
            }
            let stats = loop {
                let stats = torrent.stats();
                eprintln!("{stats:?}");
                if matches!(stats.state, TorrentState::Seeding | TorrentState::Error)
                    || (peer.is_none() && stats.state != TorrentState::Checking)
                    || !torrent.changed().await
                {
                    break stats;
                }
            };
            if stats.state != TorrentState::Seeding || !stats.is_complete() {
                return Err("nertorrent did not reach the seeding state".into());
            }
            if let Some(addr) = session.local_addr() {
                println!("NT_INTEROP_READY {addr}");
                // The orchestrator keeps this read-only seeder alive until the case ends.
                future::pending::<()>().await;
            }
            torrent.shutdown().await;
            Ok(())
        })
}
