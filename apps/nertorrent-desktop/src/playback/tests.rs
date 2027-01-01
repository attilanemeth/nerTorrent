#![allow(clippy::unwrap_used)]

use std::collections::BTreeMap;
use std::future::{pending, poll_fn, ready};
use std::net::{Ipv4Addr, SocketAddrV4};
use std::pin::Pin;
use std::task::Poll;
use std::time::Duration;

use http_body_util::{BodyExt, Full};
use hyper::body::{Body, Bytes};
use nt_api::command::{CommandOutcome, MetainfoSource};
use nt_engine::create::{CancelToken, CreateFormat, CreateOptions, create_torrent};
use nt_engine::{EngineConfig, EngineSettings, ProxyKind, ProxySettings};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::{mpsc, oneshot};
use tokio::time::{Instant, advance, timeout};

use super::body::{ChunkReader, FIRST_BYTE, PlaybackBody, Progress};
use super::server::{Rejection, reject};
use super::*;

const PIECE: usize = 32 * 1024;
const TEST_LIMIT: Duration = Duration::from_secs(10);

struct Fixture {
    engine: Arc<Engine>,
    key: TorrentKey,
    dir: tempfile::TempDir,
    payload: Vec<u8>,
}

impl Fixture {
    async fn new(paused: bool, missing: bool) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let data = dir.path().join("movie.mp4");
        let output = dir.path().join("movie.torrent");
        let payload: Vec<_> = (0..(PIECE * 2 + 19)).map(|i| (i % 251) as u8).collect();
        std::fs::write(&data, &payload).unwrap();
        create_torrent(
            &CreateOptions {
                source: data.clone(),
                output: output.clone(),
                format: CreateFormat::Hybrid,
                piece_size: Some(PIECE as u32),
                trackers: Vec::new(),
                web_seeds: Vec::new(),
                comment: None,
                private: false,
                overwrite: false,
            },
            &CancelToken::default(),
            |_| {},
        )
        .unwrap();
        if missing {
            std::fs::remove_file(data).unwrap();
        }
        let engine = Arc::new(
            Engine::start(EngineConfig {
                state_dir: dir.path().join("state"),
                settings: EngineSettings {
                    listen_port: 0,
                    enable_portmap: false,
                    enable_dht: false,
                    enable_lsd: false,
                    enable_trackers: false,
                    proxy: ProxySettings {
                        kind: ProxyKind::Socks5,
                        host: "127.0.0.1".into(),
                        port: 1,
                        force_proxy: true,
                        ..ProxySettings::default()
                    },
                    worker_threads: Some(2),
                    ..EngineSettings::default()
                },
            })
            .unwrap(),
        );
        let bytes = std::fs::read(output).unwrap();
        let CommandOutcome::Added { id } = engine
            .command(Command::AddTorrent {
                root_name: None,
                path_mappings: Vec::new(),
                source: MetainfoSource::Bytes(bytes),
                save_path: dir.path().to_owned(),
                incomplete_path: None,
                paused,
                preallocation: None,
                file_priorities: Vec::new(),
                labels: Vec::new(),
            })
            .await
            .unwrap()
        else {
            panic!("expected torrent ID");
        };
        let fixture = Self {
            engine,
            key: TorrentKey { generation: 7, id },
            dir,
            payload,
        };
        if !paused && !missing {
            fixture.wait_state(TorrentState::Seeding).await;
        }
        fixture
    }

    fn state(&self) -> TorrentState {
        self.engine.snapshot().torrents[&self.key.id].row.state
    }

    async fn wait_state(&self, expected: TorrentState) {
        timeout(TEST_LIMIT, async {
            while self.state() != expected {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("expected {expected:?}, got {:?}", self.state()));
    }

    async fn start(&self, service: &PlaybackService, resume_consent: bool) -> Launch {
        service
            .registry
            .start_on_test_transport(self.parameters(resume_consent).await)
            .await
            .unwrap()
    }

    async fn parameters(&self, resume_consent: bool) -> Start {
        let meta = self.engine.metainfo(self.key.id).await.unwrap().unwrap();
        Start {
            key: self.key,
            engine: Arc::clone(&self.engine),
            info_hash: meta.info_hash.to_string(),
            file: ntops::PlaybackCandidate {
                index: FileIndex(0),
                length: self.payload.len() as u64,
                media: *ntops::MEDIA_TYPES
                    .iter()
                    .find(|media| media.extension == "mp4")
                    .unwrap(),
                visible_file_path: "movie.mp4".into(),
                content_reason: None,
                skipped: false,
            },
            resume_consent,
        }
    }
}

struct Target {
    port: u16,
    path: String,
    transport: Option<(Handle, Arc<Lanes>)>,
}

impl Target {
    fn new(launch: &Launch, service: Option<&PlaybackService>) -> Self {
        let url = url::Url::parse(&launch.url).unwrap();
        Self {
            port: url.port().unwrap(),
            path: url.path().to_owned(),
            transport: service
                .map(|service| (service.registry.clone(), Arc::clone(&service.lanes))),
        }
    }

    fn host(&self) -> String {
        format!("127.0.0.1:{}", self.port)
    }

    async fn http(&self, method: &str, headers: &str) -> Http {
        self.raw(
            method,
            &self.path,
            &format!("Host: {}\r\n{headers}", self.host()),
        )
        .await
    }

    async fn raw(&self, method: &str, path: &str, headers: &str) -> Http {
        timeout(TEST_LIMIT, async {
            let request = format!("{method} {path} HTTP/1.1\r\n{headers}\r\n");
            if let Some((registry, lanes)) = &self.transport {
                // Drive the same Hyper connection and verified reader without an OS socket.
                let (client, socket) = tokio::io::duplex(32 * 1024);
                let task = tokio::spawn(super::server::connection(
                    socket,
                    Ipv4Addr::LOCALHOST.into(),
                    self.host().into(),
                    registry.downgrade(),
                    Arc::clone(lanes),
                ));
                let reply = Self::exchange(client, request).await;
                task.await.unwrap();
                reply
            } else {
                let client = TcpStream::connect(SocketAddrV4::new(Ipv4Addr::LOCALHOST, self.port))
                    .await
                    .unwrap();
                Self::exchange(client, request).await
            }
        })
        .await
        .expect("local HTTP request finished")
    }

    async fn exchange(mut socket: impl AsyncRead + AsyncWrite + Unpin, request: String) -> Http {
        socket.write_all(request.as_bytes()).await.unwrap();
        let mut bytes = Vec::new();
        if let Err(error) = socket.read_to_end(&mut bytes).await {
            assert_eq!(error.kind(), std::io::ErrorKind::ConnectionReset);
        }
        Http::parse(bytes)
    }
}

#[derive(Debug)]
struct Http {
    status: Option<u16>,
    headers: BTreeMap<String, String>,
    body: Vec<u8>,
}

impl Http {
    fn parse(bytes: Vec<u8>) -> Self {
        let Some(split) = bytes.windows(4).position(|bytes| bytes == b"\r\n\r\n") else {
            assert!(bytes.is_empty(), "incomplete HTTP headers");
            return Self {
                status: None,
                headers: BTreeMap::new(),
                body: Vec::new(),
            };
        };
        let mut lines = std::str::from_utf8(&bytes[..split]).unwrap().split("\r\n");
        let status = lines
            .next()
            .unwrap()
            .split_ascii_whitespace()
            .nth(1)
            .unwrap()
            .parse()
            .unwrap();
        let headers = lines
            .map(|line| {
                let (name, value) = line.split_once(':').unwrap();
                (name.to_ascii_lowercase(), value.trim().to_owned())
            })
            .collect();
        Self {
            status: Some(status),
            headers,
            body: bytes[split + 4..].to_vec(),
        }
    }
}

pub(super) struct OpenGate {
    entered: oneshot::Sender<()>,
    release: oneshot::Receiver<()>,
}

impl OpenGate {
    fn install(launch: &Launch) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
        let (entered, observed) = oneshot::channel();
        let (unlock, release) = oneshot::channel();
        *crate::lock(&launch.stream.open_gate) = Some(Self { entered, release });
        (observed, unlock)
    }

    pub(super) async fn hold(self) {
        let _ = self.entered.send(());
        let _ = self.release.await;
    }
}

fn service(fixture: &Fixture) -> PlaybackService {
    PlaybackService::new(Some(fixture.key.generation), |_| {})
}

#[tokio::test]
async fn head_and_invalid_ranges_do_not_open_readers() {
    let fixture = Fixture::new(true, true).await;
    let service = service(&fixture);
    let launch = fixture.start(&service, true).await;
    let target = Target::new(&launch, Some(&service));
    let (mut entered, _release) = OpenGate::install(&launch);

    let head = target.http("HEAD", "Range: bytes=999999-\r\n").await;
    assert_eq!(head.status, Some(200));
    assert_eq!(
        head.headers["content-length"],
        fixture.payload.len().to_string()
    );
    assert_eq!(head.headers["content-type"], "video/mp4");
    assert!(head.body.is_empty());
    assert_eq!(
        target.http("GET", "Range: bytes=9-3\r\n").await.status,
        Some(400)
    );
    assert_eq!(
        target.http("GET", "Range: bytes=999999-\r\n").await.status,
        Some(416)
    );
    assert_eq!(
        target
            .http("GET", "Range: bytes=1-2\r\nRange: bytes=3-4\r\n")
            .await
            .status,
        Some(400)
    );
    assert_eq!(entered.try_recv(), Err(oneshot::error::TryRecvError::Empty));
    assert_eq!(fixture.state(), TorrentState::Paused);
    let stream_id = launch.stream.stream_id;
    assert!(service.registry.check_resume(stream_id).await.is_ok());
    assert!(service.registry.begin(stream_id, true).await.is_ok());
    assert_eq!(
        service.registry.begin(stream_id, true).await,
        Err(ReadError::Paused)
    );
    service.set_generation(None).await;
    fixture.engine.shutdown().await;
}

#[tokio::test]
async fn verified_http_ranges_match_payload_across_pieces() {
    let fixture = Fixture::new(false, false).await;
    let service = service(&fixture);
    let launch = fixture.start(&service, false).await;
    let target = Target::new(&launch, Some(&service));
    let total = fixture.payload.len();
    let full = target.http("GET", "").await;
    assert_eq!(full.status, Some(200));
    assert_eq!(full.body, fixture.payload);
    assert_eq!(full.headers["content-length"], total.to_string());
    for (name, value) in [
        ("accept-ranges", "bytes"),
        ("cache-control", "no-store"),
        ("x-content-type-options", "nosniff"),
        ("cross-origin-resource-policy", "same-origin"),
        ("referrer-policy", "no-referrer"),
    ] {
        assert_eq!(full.headers[name], value);
    }
    let start = PIECE - 5;
    let end = PIECE + 17;
    let partial = target
        .http("GET", &format!("Range: bytes={start}-{end}\r\n"))
        .await;
    assert_eq!(partial.status, Some(206));
    assert_eq!(
        partial.headers["content-range"],
        format!("bytes {start}-{end}/{total}")
    );
    assert_eq!(
        partial.headers["content-length"],
        (end - start + 1).to_string()
    );
    assert_eq!(partial.body, fixture.payload[start..=end]);
    let suffix = target.http("GET", "Range: bytes=-12\r\n").await;
    assert_eq!(suffix.status, Some(206));
    assert_eq!(suffix.body, fixture.payload[total - 12..]);
    let with_validator = target
        .http("GET", "Range: bytes=0-8\r\nIf-Range: \"unknown\"\r\n")
        .await;
    assert_eq!(with_validator.status, Some(200));
    assert_eq!(with_validator.body, fixture.payload);
    let invalid = target
        .http("GET", &format!("Range: bytes={total}-\r\n"))
        .await;
    assert_eq!(invalid.status, Some(416));
    assert_eq!(invalid.headers["content-range"], format!("bytes */{total}"));
    assert!(invalid.body.is_empty());
    service.set_generation(None).await;
    fixture.engine.shutdown().await;
}

#[tokio::test]
async fn stream_rejects_foreign_host_and_invalid_token() {
    let fixture = Fixture::new(true, true).await;
    let service = service(&fixture);
    let launch = fixture.start(&service, true).await;
    let target = Target::new(&launch, Some(&service));
    let host = format!("Host: {}\r\n", target.host());
    for (supplied, status) in [
        ("".to_owned(), 400),
        (format!("{host}{host}"), 400),
        ("Host: localhost\r\n".to_owned(), 403),
        ("Host: 127.0.0.1:0\r\n".to_owned(), 403),
        (format!("{host}Origin: https://example.test\r\n"), 403),
        (format!("{host}Sec-Fetch-Site: cross-site\r\n"), 403),
    ] {
        assert_eq!(
            target.raw("GET", &target.path, &supplied).await.status,
            Some(status)
        );
    }
    let absolute = format!("http://example.test{}", target.path);
    assert_eq!(target.raw("GET", &absolute, &host).await.status, Some(403));
    let absolute = format!("http://{}{}", target.host(), target.path);
    assert_eq!(target.raw("HEAD", &absolute, &host).await.status, Some(200));
    let invalid = [
        format!("/stream/{}/media.mp4", "A".repeat(43)),
        "/stream/short/media.mp4".into(),
        format!("{}?q=x", target.path),
        target.path.replace("media.mp4", "media.mp3"),
        target.path.replace("media.mp4", "%6dedia.mp4"),
        target.path.replace("media.mp4", "sub/media.mp4"),
    ];
    for path in invalid {
        let reply = target
            .raw("GET", &path, &format!("{host}Range: nonsense\r\n"))
            .await;
        assert_eq!(reply.status, Some(404));
        assert!(reply.body.is_empty());
    }
    let method = target.http("POST", "").await;
    assert_eq!(method.status, Some(405));
    assert_eq!(method.headers["allow"], "GET, HEAD");
    let large = target
        .http("HEAD", &format!("X-Large: {}\r\n", "a".repeat(16 * 1024)))
        .await;
    assert_eq!(large.status, Some(431));
    assert_eq!(fixture.state(), TorrentState::Paused);
    service.set_generation(None).await;
    fixture.engine.shutdown().await;
}

#[tokio::test]
async fn tail_probe_then_seek_back_uses_newest_range() {
    let fixture = Fixture::new(false, false).await;
    let (events, mut statuses) = mpsc::unbounded_channel();
    let service = PlaybackService::new(Some(fixture.key.generation), move |event| {
        let _ = events.send(event);
    });
    let target = Target::new(&fixture.start(&service, false).await, Some(&service));
    let initial = target.http("GET", "Range: bytes=0-8\r\n").await;
    let tail = target.http("GET", "Range: bytes=-39\r\n").await;
    let back = target.http("GET", "Range: bytes=4-22\r\n").await;
    assert_eq!(initial.body, fixture.payload[..9]);
    assert_eq!(tail.body, fixture.payload[fixture.payload.len() - 39..]);
    assert_eq!(back.body, fixture.payload[4..23]);
    assert_eq!([initial.status, tail.status, back.status], [Some(206); 3]);
    assert_eq!(
        statuses.try_recv().unwrap().flow,
        FlowStatus::StartingPlayer
    );
    assert_eq!(statuses.try_recv().unwrap().flow, FlowStatus::Streaming);
    assert_eq!(
        service.registry.list().await.unwrap().playbacks[0].flow,
        FlowStatus::Streaming
    );
    service.set_generation(None).await;
    fixture.engine.shutdown().await;
}

#[tokio::test]
async fn pause_remove_restart_and_stop_revoke_streams() {
    let fixture = Fixture::new(true, true).await;
    let service = service(&fixture);
    let launch = fixture.start(&service, true).await;
    let target = Target::new(&launch, Some(&service));
    let (entered, release) = OpenGate::install(&launch);
    let get = tokio::spawn(async move { target.http("GET", "Range: bytes=0-12\r\n").await });
    timeout(TEST_LIMIT, entered).await.unwrap().unwrap();

    let settings = crate::settings_store::SettingsStore::new(
        fixture.dir.path().join("settings.json"),
        Ok(crate::settings::SavedSettings::default()),
    );
    let host = crate::remote::DesktopHost::new(
        Arc::new(settings),
        Arc::clone(&fixture.engine),
        fixture.key.generation,
        service.clone(),
        Arc::default(),
    );
    let remote = ntweb::Web::new(ntweb::WebConfig::default())
        .with_api(Arc::clone(&fixture.engine), Arc::new(host));
    let request = hyper::Request::post("/api/v1/cmd/pause")
        .header("Host", "127.0.0.1:9092")
        .header("Content-Type", "application/json")
        .header("X-NT-Request", "1")
        .body(Full::new(Bytes::from(
            serde_json::json!({ "ids": [fixture.key.id] }).to_string(),
        )))
        .unwrap();
    let pause = remote.handle(Ipv4Addr::LOCALHOST.into(), request);
    tokio::pin!(pause);
    // Drive Pause to its queued state while the GET owns the open/seek lane.
    tokio::select! {
        biased;
        result = pause.as_mut() => panic!("Pause completed before GET open was released: {:?}", result.map(|reply| reply.status())),
        () = ready(()) => {}
    }
    release.send(()).unwrap();
    let pause = timeout(TEST_LIMIT, pause).await.unwrap().unwrap();
    assert_eq!(pause.status(), hyper::StatusCode::OK);
    assert_eq!(fixture.state(), TorrentState::Paused);
    let reply = get.await.unwrap();
    assert!(matches!(reply.status, None | Some(404)));
    assert!(reply.body.is_empty());
    assert!(service.registry.list().await.unwrap().playbacks.is_empty());
    let old_target = Target::new(&launch, Some(&service));
    // Keep the listener alive with a new token. The old token cannot resume the torrent.
    let stopped = fixture.start(&service, true).await;
    assert_eq!(old_target.http("GET", "").await.status, Some(404));
    assert_eq!(fixture.state(), TorrentState::Paused);

    service.registry.stop(stopped.stream.stream_id, None).await;
    assert!(*stopped.stream.stopped.borrow());
    let removed = fixture.start(&service, true).await;
    service
        .remove(
            Arc::clone(&fixture.engine),
            fixture.key.generation,
            fixture.key.id,
            false,
        )
        .await
        .unwrap();
    assert!(*removed.stream.stopped.borrow());
    assert!(
        !fixture
            .engine
            .snapshot()
            .torrents
            .contains_key(&fixture.key.id)
    );
    fixture.engine.shutdown().await;

    let fresh_engine = Fixture::new(false, false).await;
    let restart = fresh_engine.start(&service, false).await;
    let target = Target::new(&restart, Some(&service));
    service.set_generation(None).await;
    assert!(*restart.stream.stopped.borrow());
    assert!(service.registry.list().await.unwrap().playbacks.is_empty());
    assert_eq!(target.http("GET", "").await.status, Some(404));
    fresh_engine.engine.shutdown().await;
}

#[tokio::test]
async fn playback_listener_binds_loopback_and_drains_on_shutdown() {
    let fixture = Fixture::new(false, false).await;
    let service = service(&fixture);
    let launch = service
        .registry
        .start(fixture.parameters(false).await)
        .await
        .expect("playback requires permission to bind a local loopback socket");
    let target = Target::new(&launch, None);
    let reply = target.http("GET", "Range: bytes=0-8\r\n").await;
    assert_eq!(reply.status, Some(206));
    assert_eq!(reply.body, fixture.payload[..9]);
    service.set_generation(None).await;
    assert!(
        TcpStream::connect(SocketAddrV4::new(Ipv4Addr::LOCALHOST, target.port))
            .await
            .is_err()
    );
    fixture.engine.shutdown().await;
}

#[tokio::test]
async fn failed_player_launch_revokes_token_without_logging_url() {
    let fixture = Fixture::new(true, true).await;
    let (events, mut statuses) = mpsc::unbounded_channel();
    let service = PlaybackService::new(Some(fixture.key.generation), move |event| {
        let _ = events.send(event);
    });
    let launch = fixture.start(&service, true).await;
    let target = Target::new(&launch, Some(&service));
    let mut stopped = launch.stream.stopped.clone();
    // Platform errors can contain the command line. The backend drops that detail.
    let error = service
        .launch_with(launch, |url| {
            Err(std::io::Error::other(format!("could not open {url}")))
        })
        .await
        .unwrap_err();
    assert_eq!(error, PlaybackError::PlayerLaunch);
    let serialized = serde_json::to_string(&error).unwrap();
    assert!(!serialized.contains(&target.path));
    assert!(!serialized.contains("127.0.0.1"));
    assert_eq!(
        statuses.try_recv().unwrap().flow,
        FlowStatus::StartingPlayer
    );
    let last = statuses.try_recv().unwrap();
    assert_eq!(last.flow, FlowStatus::Error(PlaybackError::PlayerLaunch));
    assert!(!last.active);
    let event = serde_json::to_value(last).unwrap();
    assert!(!event.to_string().contains(&target.path));
    assert_eq!(event["status"], "error");
    assert_eq!(event["error"]["code"], "player_launch");
    assert!(stopped.has_changed().unwrap_or(true));
    assert!(*stopped.borrow_and_update());
    let valid = fixture.start(&service, true).await;
    assert_eq!(Target::new(&valid, Some(&service)).port, target.port);
    assert_eq!(target.http("GET", "").await.status, Some(404));
    service.set_generation(None).await;
    fixture.engine.shutdown().await;
}

#[tokio::test]
async fn new_play_replaces_previous_token_and_unused_tokens_expire() {
    let fixture = Fixture::new(true, true).await;
    let service = service(&fixture);
    let first = fixture.start(&service, true).await;
    let old_url = url::Url::parse(&first.url).unwrap();
    let token = old_url.path().split('/').nth(2).unwrap().to_owned();
    assert!(
        service
            .registry
            .lookup(token.clone(), "mp4".into())
            .await
            .is_some()
    );
    let second = fixture.start(&service, true).await;
    tokio::time::pause();
    assert!(service.registry.lookup(token, "mp4".into()).await.is_none());
    assert!(*first.stream.stopped.borrow());
    let new_url = url::Url::parse(&second.url).unwrap();
    let token = new_url.path().split('/').nth(2).unwrap().to_owned();
    advance(Duration::from_secs(59)).await;
    assert!(
        service
            .registry
            .lookup(token.clone(), "mp4".into())
            .await
            .is_some()
    );
    advance(Duration::from_secs(1)).await;
    assert!(service.registry.lookup(token, "mp4".into()).await.is_none());
    assert!(*second.stream.stopped.borrow());
    assert_eq!(
        Target::new(&second, Some(&service))
            .http("GET", "Range: unparseable\r\n")
            .await
            .status,
        Some(404)
    );
    service.set_generation(None).await;
    tokio::time::resume();
    fixture.engine.shutdown().await;
}

#[tokio::test]
async fn token_idle_time_starts_after_get_and_lifetime_always_expires() {
    let fixture = Fixture::new(true, true).await;
    let service = service(&fixture);
    let launch = fixture.start(&service, true).await;
    let next = fixture.parameters(true).await;
    tokio::time::pause();

    let permit = launch.stream.admit().unwrap();
    advance(Duration::from_secs(301)).await;
    assert_eq!(service.registry.list().await.unwrap().playbacks.len(), 1);
    drop(permit);
    advance(Duration::from_secs(299)).await;
    assert_eq!(service.registry.list().await.unwrap().playbacks.len(), 1);
    advance(Duration::from_secs(1)).await;
    assert!(service.registry.list().await.unwrap().playbacks.is_empty());

    let launch = service
        .registry
        .start_on_test_transport(next)
        .await
        .unwrap();
    let _active = launch.stream.admit().unwrap();
    advance(Duration::from_secs(24 * 60 * 60)).await;
    assert!(service.registry.list().await.unwrap().playbacks.is_empty());
    assert!(*launch.stream.stopped.borrow());

    service.set_generation(None).await;
    tokio::time::resume();
    fixture.engine.shutdown().await;
}

struct TestReader {
    first: Option<Bytes>,
    pulls: mpsc::UnboundedSender<()>,
    dropped: Option<oneshot::Sender<()>>,
}

impl Drop for TestReader {
    fn drop(&mut self) {
        if let Some(dropped) = self.dropped.take() {
            let _ = dropped.send(());
        }
    }
}

impl ChunkReader for TestReader {
    async fn next_chunk(&mut self) -> Result<Option<Bytes>, ReadError> {
        let _ = self.pulls.send(());
        match self.first.take() {
            Some(bytes) => Ok(Some(bytes)),
            None => pending().await,
        }
    }
}

fn test_reader(
    first: Option<Bytes>,
) -> (
    TestReader,
    mpsc::UnboundedReceiver<()>,
    oneshot::Receiver<()>,
) {
    let (pulls, received) = mpsc::unbounded_channel();
    let (notify, dropped) = oneshot::channel();
    (
        TestReader {
            first,
            pulls,
            dropped: Some(notify),
        },
        received,
        dropped,
    )
}

async fn progress(fixture: &Fixture, service: &PlaybackService) -> Progress {
    let launch = fixture.start(service, true).await;
    let attempt = service
        .registry
        .begin(launch.stream.stream_id, false)
        .await
        .unwrap();
    Progress {
        stream: launch.stream,
        registry: service.registry.clone(),
        attempt,
    }
}

#[tokio::test]
async fn blocked_player_bounds_reads_and_releases_on_disconnect() {
    let fixture = Fixture::new(true, true).await;
    let service = service(&fixture);
    let progress = progress(&fixture, &service).await;
    let permit = progress.stream.admit().unwrap();
    let other_get = progress.stream.admit().unwrap();
    assert!(progress.stream.admit().is_none());
    let (reader, mut pulls, dropped) = test_reader(Some(Bytes::from_static(b"first")));
    let mut body = PlaybackBody::start(
        reader,
        10,
        permit,
        progress.clone(),
        Instant::now() + FIRST_BYTE,
    )
    .await
    .unwrap();
    pulls.recv().await.unwrap();
    tokio::task::yield_now().await;
    assert_eq!(pulls.try_recv(), Err(mpsc::error::TryRecvError::Empty));
    let first = body.frame().await.unwrap().unwrap();
    assert_eq!(first.into_data().unwrap(), b"first"[..]);
    pulls.recv().await.unwrap(); // the second pull has started and is still pending
    drop(body);
    timeout(TEST_LIMIT, dropped).await.unwrap().unwrap();
    assert!(progress.stream.admit().is_some());
    drop(other_get);
    service.set_generation(None).await;
    fixture.engine.shutdown().await;
}

#[tokio::test]
async fn piece_timeout_before_and_after_headers() {
    let fixture = Fixture::new(true, true).await;
    let service = service(&fixture);
    let progress = progress(&fixture, &service).await;
    tokio::time::pause();
    let (reader, mut pulls, _) = test_reader(None);
    let permit = progress.stream.admit().unwrap();
    let first = tokio::spawn(PlaybackBody::start(
        reader,
        10,
        permit,
        progress.clone(),
        Instant::now() + FIRST_BYTE,
    ));
    pulls.recv().await.unwrap();
    advance(FIRST_BYTE - Duration::from_secs(1)).await;
    assert!(!first.is_finished());
    advance(Duration::from_secs(1)).await;
    let Err(error) = first.await.unwrap() else {
        panic!("expected first-byte timeout")
    };
    assert_eq!(error, PlaybackError::PieceTimeout);
    let response = reject(Rejection::Timeout, 10, &progress).await;
    assert_eq!(response.status(), hyper::StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(response.headers()["retry-after"], "2");

    let (reader, mut pulls, _) = test_reader(Some(Bytes::from_static(b"first")));
    let permit = progress.stream.admit().unwrap();
    let mut body = PlaybackBody::start(
        reader,
        10,
        permit,
        progress.clone(),
        Instant::now() + FIRST_BYTE,
    )
    .await
    .unwrap();
    pulls.recv().await.unwrap();
    assert!(body.frame().await.unwrap().is_ok());
    pulls.recv().await.unwrap();
    advance(Duration::from_secs(29)).await;
    poll_fn(|cx| {
        assert!(Pin::new(&mut body).poll_frame(cx).is_pending());
        Poll::Ready(())
    })
    .await;
    advance(Duration::from_secs(1)).await;
    assert!(matches!(
        body.frame().await,
        Some(Err(PlaybackError::PieceTimeout))
    ));
    drop(body);
    service.set_generation(None).await;
    tokio::time::resume();
    fixture.engine.shutdown().await;
}
