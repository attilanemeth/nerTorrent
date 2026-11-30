//! M2 idle TCP regression test for macOS.
//!
//! Run with `ulimit -Sn 4096` (or higher) and
//! `cargo test -p nt-session --release --test idle_conns -- --ignored --nocapture`.
//! Set `NT_IDLE_SECONDS` to a positive integer for a shorter smoke run (default: 60).
//! RSS and user + system CPU time (`ps`, 10 ms resolution) include both sides of each
//! connection. Use the default duration for a representative CPU measurement.

#![cfg(target_os = "macos")]
#![forbid(unsafe_code)]

use std::io;
use std::net::SocketAddr;
use std::path::Path;
use std::process::Command;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use nt_bencode::OwnedValue;
use nt_core::Id20;
use nt_metainfo::Metainfo;
use nt_session::{Session, SessionConfig, TorrentHandle, TorrentState, TorrentStats};
use nt_wire::{Decoder, EXT_HANDSHAKE_ID, ExtendedHandshake, Handshake, Message, Reserved, encode};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::runtime::Handle;
use tokio::sync::mpsc;
use tokio::task::{JoinError, JoinSet};
use tokio::time::{self, Instant, MissedTickBehavior};

const PEER_COUNT: usize = 2000;
// Two descriptors per connection plus room for the listener, runtime, files and ps.
const MIN_NOFILE: u64 = 4096;
// Keep the number of simultaneous connects below a typical listen backlog.
const CONNECT_BATCH: usize = 64;
const SETUP_TIMEOUT: Duration = Duration::from_secs(30);
const CLEANUP_TIMEOUT: Duration = Duration::from_secs(10);
const KEEPALIVE_INTERVAL: Duration = Duration::from_secs(30);
// Allow a 125 MiB RSS increase for both endpoints and allocation overhead at this scale.
const MAX_RSS_KIB_PER_CONN: u64 = 64;
// A swarm with no payload should spend nearly all its time asleep across both endpoints.
const MAX_CPU_PERCENT: f64 = 2.0;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "macOS loopback performance scenario with 2000 peers"]
async fn idle_connections() -> Result<(), Box<dyn std::error::Error>> {
    if let Some(limit) = soft_fd_limit()?
        && limit < MIN_NOFILE
    {
        eprintln!(
            "Skipping {PEER_COUNT} idle peers: soft fd limit is {limit}; run `ulimit -Sn {MIN_NOFILE}` before cargo test"
        );
        return Ok(());
    }
    let idle_for = match std::env::var("NT_IDLE_SECONDS") {
        Ok(value) => Duration::from_secs(value.parse()?),
        Err(std::env::VarError::NotPresent) => Duration::from_secs(60),
        Err(err) => return Err(err.into()),
    };
    assert!(!idle_for.is_zero(), "NT_IDLE_SECONDS must be positive");

    // Fixture I/O and ps run on the test thread that drives this future.
    let dir = tempfile::tempdir()?;
    let metainfo = seed_fixture(dir.path())?;
    let session = Session::new(SessionConfig {
        listen_addr: Some(SocketAddr::from(([127, 0, 0, 1], 0))),
        max_peers_per_torrent: PEER_COUNT,
        max_connections: PEER_COUNT + 100,
        max_inflight_handshakes: CONNECT_BATCH * 4,
        enable_trackers: false,
        enable_dht: false,
        enable_pex: false,
        enable_portmap: false,
        queue: nt_session::queue::QueueConfig::unlimited(),
        ..SessionConfig::default()
    })
    .await
    .map_err(|err| {
        io::Error::new(
            err.kind(),
            format!("could not start loopback seeder: {err}"),
        )
    })?;
    let addr = session.local_addr().expect("loopback listener");
    let mut torrent = session.add_torrent(metainfo, dir.path())?;
    let seeded = time::timeout(SETUP_TIMEOUT, torrent.wait_active_seeding()).await?;
    assert_eq!(seeded.state, TorrentState::Seeding, "{seeded:?}");

    let metrics = Handle::current().metrics();
    let baseline_tasks = metrics.num_alive_tasks();
    let baseline = process_sample()?;
    let mut peers = JoinSet::new();
    time::timeout(SETUP_TIMEOUT, connect_peers(addr, &torrent, &mut peers))
        .await
        .expect("timed out completing peer handshakes")?;
    time::timeout(
        SETUP_TIMEOUT,
        wait_for_stats(&mut torrent, |stats| stats.peers == PEER_COUNT),
    )
    .await
    .unwrap_or_else(|_| {
        panic!(
            "timed out waiting for {PEER_COUNT} peers: {:?}",
            torrent.stats()
        )
    })?;

    let start = process_sample()?;
    let deadline = start
        .at
        .checked_add(idle_for)
        .expect("NT_IDLE_SECONDS is too large");
    tokio::select! {
        biased;
        exit = peers.join_next() => return Err(unexpected_peer_exit(exit).into()),
        () = time::sleep_until(deadline) => {}
    }
    let end = process_sample()?;
    if let Some(exit) = peers.try_join_next() {
        return Err(unexpected_peer_exit(Some(exit)).into());
    }
    let established = torrent.stats();
    let idle_tasks = metrics.num_alive_tasks();
    assert_eq!(established.state, TorrentState::Seeding, "{established:?}");
    assert_eq!(established.peers, PEER_COUNT, "{established:?}");
    assert_eq!(established.connecting, 0, "{established:?}");
    assert_eq!(
        established.uploaded + established.downloaded,
        0,
        "{established:?}"
    );

    let cleanup_started = Instant::now();
    peers.abort_all();
    time::timeout(CLEANUP_TIMEOUT, async {
        while let Some(exit) = peers.join_next().await {
            if !matches!(&exit, Err(err) if err.is_cancelled()) {
                return Err(unexpected_peer_exit(Some(exit)));
            }
        }
        wait_for_stats(&mut torrent, |stats| {
            stats.peers == 0 && stats.connecting == 0 && metrics.num_alive_tasks() == baseline_tasks
        })
        .await
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "peer cleanup timed out: {:?}, {} runtime tasks (baseline {baseline_tasks})",
            torrent.stats(),
            metrics.num_alive_tasks()
        )
    })?;
    let cleanup_elapsed = cleanup_started.elapsed();
    let final_tasks = metrics.num_alive_tasks();
    time::timeout(CLEANUP_TIMEOUT, torrent.shutdown()).await?;
    session.shutdown().await;

    let wall = end.at.duration_since(start.at);
    let cpu_seconds = end.cpu_seconds - start.cpu_seconds;
    assert!(cpu_seconds >= 0.0, "process CPU time went backwards");
    let cpu_percent = 100.0 * cpu_seconds / wall.as_secs_f64();
    let rss_growth = start
        .rss_kib
        .max(end.rss_kib)
        .saturating_sub(baseline.rss_kib);
    let rss_per_conn = rss_growth as f64 / PEER_COUNT as f64;
    println!(
        "{PEER_COUNT} idle peers for {:.3} s; RSS {} KiB baseline, {} KiB idle start, \
         {} KiB idle end ({rss_per_conn:.2} KiB/connection); CPU {cpu_seconds:.2} s \
         ({cpu_percent:.2}% of one core); runtime tasks {baseline_tasks} -> {idle_tasks} \
         -> {final_tasks}; connected peers 0 -> {} -> 0 (cleanup {:.3} s)",
        wall.as_secs_f64(),
        baseline.rss_kib,
        start.rss_kib,
        end.rss_kib,
        established.peers,
        cleanup_elapsed.as_secs_f64(),
    );
    assert!(
        rss_growth <= MAX_RSS_KIB_PER_CONN * PEER_COUNT as u64,
        "RSS growth {rss_per_conn:.2} KiB/connection exceeds {MAX_RSS_KIB_PER_CONN} KiB/connection"
    );
    assert!(
        cpu_percent < MAX_CPU_PERCENT,
        "idle CPU {cpu_percent:.2}% exceeds the {MAX_CPU_PERCENT:.2}% budget"
    );
    Ok(())
}

fn seed_fixture(dir: &Path) -> Result<Metainfo, Box<dyn std::error::Error>> {
    const NAME: &str = "idle-seed.bin";
    let data = b"nertorrent idle swarm fixture";
    std::fs::write(dir.join(NAME), data)?;
    let info = OwnedValue::dict()
        .with("length", data.len() as i64)
        .with("name", NAME)
        .with("piece length", i64::from(nt_core::BLOCK_SIZE))
        .with("pieces", nt_hash::sha1(data).0.as_slice());
    Ok(Metainfo::from_bytes(
        &OwnedValue::dict().with("info", info).to_bytes(),
    )?)
}

async fn wait_for_stats(
    torrent: &mut TorrentHandle,
    ready: impl Fn(&TorrentStats) -> bool,
) -> io::Result<()> {
    loop {
        let stats = torrent.stats();
        if stats.state != TorrentState::Seeding {
            return Err(io::Error::other(format!(
                "unexpected torrent state: {stats:?}"
            )));
        }
        if ready(&stats) {
            return Ok(());
        }
        if !torrent.changed().await {
            return Err(io::Error::other("torrent stopped publishing stats"));
        }
    }
}

async fn connect_peers(
    addr: SocketAddr,
    torrent: &TorrentHandle,
    peers: &mut JoinSet<io::Result<()>>,
) -> io::Result<()> {
    let info_hash = torrent.info_hash();
    let (ready_tx, mut ready_rx) = mpsc::channel(CONNECT_BATCH);
    for first in (0..PEER_COUNT).step_by(CONNECT_BATCH) {
        let batch = first..(first + CONNECT_BATCH).min(PEER_COUNT);
        for index in batch.clone() {
            let ready = ready_tx.clone();
            peers.spawn(async move {
                fake_peer(index, addr, info_hash, ready)
                    .await
                    .map_err(|err| io::Error::other(format!("peer {index}: {err}")))
            });
        }
        for _ in batch {
            tokio::select! {
                biased;
                exit = peers.join_next() => return Err(unexpected_peer_exit(exit)),
                Some(()) = ready_rx.recv() => {}
            }
        }
    }
    Ok(())
}

fn unexpected_peer_exit(exit: Option<Result<io::Result<()>, JoinError>>) -> io::Error {
    match exit {
        Some(Ok(Err(err))) => err,
        Some(Err(err)) => io::Error::other(err),
        _ => io::Error::other("fake peer exited before teardown"),
    }
}

async fn fake_peer(
    index: usize,
    addr: SocketAddr,
    info_hash: Id20,
    ready: mpsc::Sender<()>,
) -> io::Result<()> {
    let mut stream = TcpStream::connect(addr).await?;
    stream.set_nodelay(true)?;
    let mut input = exchange_handshakes(&mut stream, index, info_hash).await?;
    ready.send(()).await.map_err(io::Error::other)?;
    drop(ready);

    let mut keepalive = BytesMut::new();
    encode(&Message::KeepAlive, &mut keepalive);
    // Spread keepalives evenly across the interval to avoid a synchronized burst.
    let offset = Duration::from_millis(1) + KEEPALIVE_INTERVAL * index as u32 / PEER_COUNT as u32;
    let mut tick = time::interval_at(Instant::now() + offset, KEEPALIVE_INTERVAL);
    tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let decoder = Decoder::default()
        .with_max_message_len(0)
        .with_max_block_len(0);
    loop {
        tokio::select! {
            _ = tick.tick() => stream.write_all(&keepalive).await?,
            message = read_message(&mut stream, &mut input, &decoder) => {
                if !matches!(message?, Message::KeepAlive) {
                    return Err(io::Error::other("expected only keepalives during idle"));
                }
            }
        }
    }
}

async fn exchange_handshakes(
    stream: &mut TcpStream,
    index: usize,
    info_hash: Id20,
) -> io::Result<BytesMut> {
    let mut id = *b"-NTIDLE-000000000000";
    id[12..].copy_from_slice(&(index as u64).to_be_bytes());
    let mut hello = BytesMut::new();
    Handshake {
        reserved: Reserved::NONE.with_extension_protocol(true),
        info_hash,
        peer_id: Id20(id),
    }
    .encode(&mut hello);
    encode(&Message::Bitfield(Bytes::from_static(&[0])), &mut hello);
    encode(&ExtendedHandshake::default().to_message(), &mut hello);
    stream.write_all(&hello).await?;

    let mut input = BytesMut::with_capacity(256);
    let remote = loop {
        if let Some(handshake) = Handshake::decode(&mut input).map_err(io::Error::other)? {
            break handshake;
        }
        read_more(stream, &mut input).await?;
    };
    if remote.info_hash != info_hash || !remote.reserved.extension_protocol() {
        return Err(io::Error::other("unexpected BitTorrent handshake"));
    }
    let decoder = Decoder::default()
        .with_max_message_len(1024)
        .with_max_block_len(0);
    let (mut bitfield, mut extended) = (false, false);
    while !(bitfield && extended) {
        match read_message(stream, &mut input, &decoder).await? {
            Message::Bitfield(bits) if !bitfield && bits.as_ref() == [0x80] => bitfield = true,
            Message::Extended {
                id: EXT_HANDSHAKE_ID,
                payload,
            } if !extended => {
                ExtendedHandshake::decode(&payload).map_err(io::Error::other)?;
                extended = true;
            }
            _ => return Err(io::Error::other("unexpected initial peer message")),
        }
    }
    Ok(input)
}

async fn read_message(
    stream: &mut TcpStream,
    input: &mut BytesMut,
    decoder: &Decoder,
) -> io::Result<Message> {
    loop {
        if let Some(message) = decoder.decode(input).map_err(io::Error::other)? {
            return Ok(message);
        }
        read_more(stream, input).await?;
    }
}

async fn read_more(stream: &mut TcpStream, input: &mut BytesMut) -> io::Result<()> {
    if stream.read_buf(input).await? == 0 {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "session closed the socket",
        ));
    }
    Ok(())
}

fn soft_fd_limit() -> Result<Option<u64>, Box<dyn std::error::Error>> {
    let output = command_output(Command::new("/bin/sh").args(["-c", "ulimit -Sn"]))?;
    match output.trim() {
        "unlimited" => Ok(None),
        limit => Ok(Some(limit.parse()?)),
    }
}

#[derive(Debug)]
struct ProcessSample {
    at: Instant,
    rss_kib: u64,
    cpu_seconds: f64,
}

fn process_sample() -> Result<ProcessSample, Box<dyn std::error::Error>> {
    let pid = std::process::id().to_string();
    let output = command_output(
        Command::new("/bin/ps")
            .env("LC_ALL", "C")
            .args(["-o", "rss=", "-o", "time=", "-p", &pid]),
    )?;
    let at = Instant::now();
    let mut fields = output.split_ascii_whitespace();
    let (Some(rss), Some(cpu), None) = (fields.next(), fields.next(), fields.next()) else {
        return Err(io::Error::other(format!("unexpected ps sample: {output:?}")).into());
    };
    // Darwin ps prints accumulated user + system CPU time as minutes:seconds.centiseconds.
    let (minutes, seconds) = cpu
        .split_once(':')
        .ok_or_else(|| io::Error::other(format!("unexpected ps CPU time: {cpu:?}")))?;
    Ok(ProcessSample {
        at,
        rss_kib: rss.parse()?,
        cpu_seconds: minutes.parse::<u64>()? as f64 * 60.0 + seconds.parse::<f64>()?,
    })
}

fn command_output(command: &mut Command) -> Result<String, Box<dyn std::error::Error>> {
    let output = command.output().map_err(|err| {
        io::Error::new(
            err.kind(),
            format!("could not run {}: {err}", command.get_program().display()),
        )
    })?;
    if !output.status.success() {
        return Err(io::Error::other(format!(
            "{} exited with {}: {}",
            command.get_program().display(),
            output.status,
            String::from_utf8_lossy(&output.stderr),
        ))
        .into());
    }
    Ok(String::from_utf8(output.stdout)?)
}
