#![allow(clippy::unwrap_used)]
//! Metainfo URL integration tests using loopback HTTP servers and an explicit proxy.

use std::time::Duration;

use nt_api::command::{
    Command, CommandErrorCode, CommandOutcome, FetchedMetainfo, LimitScope, Limits, MetainfoUrl,
};
use nt_engine::{Engine, EngineConfig, EngineSettings, ProxyKind, ProxySettings};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

const TORRENT: &[u8] =
    b"d4:infod6:lengthi1e4:name1:x12:piece lengthi16384e6:pieces20:00000000000000000000ee";
const MAGNET: &str = "magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567";
const WATCHDOG: Duration = Duration::from_secs(5);

fn settings() -> EngineSettings {
    EngineSettings {
        listen_port: 0,
        enable_portmap: false,
        enable_dht: false,
        enable_trackers: false,
        ..EngineSettings::default()
    }
}

fn engine(dir: &tempfile::TempDir, settings: EngineSettings) -> Engine {
    Engine::start(EngineConfig {
        state_dir: dir.path().to_path_buf(),
        settings,
    })
    .unwrap()
}

async fn listener() -> (TcpListener, String) {
    let socket = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/file.torrent", socket.local_addr().unwrap());
    (socket, url)
}

async fn receive_request(listener: &TcpListener) -> (TcpStream, String) {
    let (mut stream, _) = listener.accept().await.unwrap();
    let mut headers = Vec::new();
    while !headers.ends_with(b"\r\n\r\n") {
        assert!(headers.len() < 8192, "request headers exceed test limit");
        headers.push(stream.read_u8().await.unwrap());
    }
    (stream, String::from_utf8(headers).unwrap())
}

async fn send_body(stream: &mut TcpStream, body: &[u8]) {
    let headers = format!(
        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    stream.write_all(headers.as_bytes()).await.unwrap();
    stream.write_all(body).await.unwrap();
}

#[tokio::test]
async fn metainfo_url_refuses_loopback_by_default() {
    let dir = tempfile::tempdir().unwrap();
    let engine = engine(&dir, settings());
    let mut req = MetainfoUrl::new("http://127.0.0.1:1/file.torrent?passkey=private-query");
    req.cookie = Some("session=private-cookie".into());
    let error = engine.fetch_metainfo(req).await.unwrap_err();
    assert_eq!(error.code, CommandErrorCode::Network);
    assert!(error.message.contains("blocked by address policy"));
    assert!(!error.message.contains("private-query"));
    assert!(!error.message.contains("private-cookie"));
    engine.shutdown().await;
}

#[tokio::test]
async fn metainfo_url_allows_loopback_and_validates_body_with_opt_in() {
    let dir = tempfile::tempdir().unwrap();
    let (listener, url) = listener().await;
    let engine = engine(
        &dir,
        EngineSettings {
            metainfo_url_allow_local: true,
            ..settings()
        },
    );
    let server = async {
        for body in [TORRENT, b"this is not a torrent"] {
            let (mut stream, _) = receive_request(&listener).await;
            send_body(&mut stream, body).await;
        }
        let (mut stream, _) = receive_request(&listener).await;
        let redirect =
            format!("HTTP/1.1 302 Found\r\nLocation: {MAGNET}\r\nContent-Length: 0\r\n\r\n");
        stream.write_all(redirect.as_bytes()).await.unwrap();
    };
    let fetch = async {
        let req = MetainfoUrl::new(url);
        assert_eq!(
            engine.fetch_metainfo(req.clone()).await.unwrap(),
            FetchedMetainfo::Torrent(TORRENT.to_vec())
        );
        assert_eq!(
            engine.fetch_metainfo(req.clone()).await.unwrap_err().code,
            CommandErrorCode::InvalidInput
        );
        assert_eq!(
            engine.fetch_metainfo(req).await.unwrap(),
            FetchedMetainfo::Magnet(MAGNET.into())
        );
        assert!(engine.snapshot().torrents.is_empty());
    };
    tokio::time::timeout(WATCHDOG, async { tokio::join!(server, fetch) })
        .await
        .unwrap();
    engine.shutdown().await;
}

#[tokio::test]
async fn metainfo_url_uses_tracker_or_web_seed_proxy() {
    for (trackers, web_seeds) in [(true, false), (false, true)] {
        let dir = tempfile::tempdir().unwrap();
        let (proxy, _) = listener().await;
        let addr = proxy.local_addr().unwrap();
        let engine = engine(
            &dir,
            EngineSettings {
                proxy: ProxySettings {
                    kind: ProxyKind::Http,
                    host: addr.ip().to_string(),
                    port: addr.port(),
                    peers: false,
                    trackers,
                    web_seeds,
                    ..ProxySettings::default()
                },
                ..settings()
            },
        );
        let url = "http://metainfo.example.test/file.torrent?passkey=test";
        let mut req = MetainfoUrl::new(url);
        req.cookie = Some("session=fixture".into());
        let serve = async {
            let (mut stream, headers) = receive_request(&proxy).await;
            assert_eq!(
                headers.lines().next().unwrap(),
                format!("GET {url} HTTP/1.1")
            );
            assert!(
                headers
                    .lines()
                    .any(|line| line.eq_ignore_ascii_case("cookie: session=fixture"))
            );
            send_body(&mut stream, TORRENT).await;
        };
        let (_, document) = tokio::time::timeout(WATCHDOG, async {
            tokio::join!(serve, engine.fetch_metainfo(req))
        })
        .await
        .unwrap();
        assert_eq!(
            document.unwrap(),
            FetchedMetainfo::Torrent(TORRENT.to_vec())
        );
        engine.shutdown().await;
    }
}

#[tokio::test]
async fn metainfo_url_stall_leaves_the_actor_responsive() {
    let dir = tempfile::tempdir().unwrap();
    let (listener, url) = listener().await;
    let engine = engine(
        &dir,
        EngineSettings {
            metainfo_url_allow_local: true,
            ..settings()
        },
    );
    let fetch = engine.fetch_metainfo(MetainfoUrl::new(url));
    tokio::pin!(fetch);
    tokio::time::timeout(WATCHDOG, async {
        let (mut stream, _) = tokio::select! {
            response = &mut fetch => panic!("fetch completed before the response: {response:?}"),
            request = receive_request(&listener) => request,
        };
        // The socket stays open with no response until the command is answered.
        assert!(matches!(
            engine
                .command(Command::SetLimits {
                    scope: LimitScope::Global,
                    limits: Limits {
                        download: Some(50_000),
                        upload: None
                    },
                })
                .await
                .unwrap(),
            CommandOutcome::Accepted
        ));
        send_body(&mut stream, TORRENT).await;
        assert_eq!(
            fetch.await.unwrap(),
            FetchedMetainfo::Torrent(TORRENT.to_vec())
        );
    })
    .await
    .unwrap();
    engine.shutdown().await;
}
