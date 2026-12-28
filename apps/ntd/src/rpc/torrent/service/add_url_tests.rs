use std::time::Duration;

use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::timeout;

use crate::rpc::Rpc;
use crate::testutil::{TestDaemon, offline_settings};

const MAGNET_HASH: &str = "0123456789abcdef0123456789abcdef01234567";
const TORRENT: &[u8] =
    b"d4:infod6:lengthi1e4:name1:x12:piece lengthi16384e6:pieces20:00000000000000000000ee";
const WATCHDOG: Duration = Duration::from_secs(5);

fn daemon_allowing_local_urls() -> TestDaemon {
    let mut settings = offline_settings();
    settings.metainfo_url_allow_local = true;
    TestDaemon::start_with_settings(tempfile::tempdir().unwrap(), settings)
}

async fn listener() -> (TcpListener, String) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/file.torrent", listener.local_addr().unwrap());
    (listener, url)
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

async fn send_torrent(stream: &mut TcpStream) {
    let headers = format!(
        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        TORRENT.len(),
    );
    stream.write_all(headers.as_bytes()).await.unwrap();
    stream.write_all(TORRENT).await.unwrap();
}

async fn add(rpc: &Rpc, filename: &str, cookies: Option<&str>) -> Value {
    rpc.handle(json!({"method": "torrent-add", "arguments": {
        "filename": filename, "cookies": cookies, "paused": true,
    }}))
    .await
}

#[tokio::test]
async fn torrent_add_downloads_http_metainfo_with_cookies() {
    let (listener, url) = listener().await;
    let daemon = daemon_allowing_local_urls();
    let rpc = daemon.rpc();
    let server = async {
        let (mut stream, headers) = receive_request(&listener).await;
        assert!(headers.starts_with("GET /file.torrent HTTP/1.1\r\n"));
        assert!(headers.lines().any(|header| {
            header.split_once(':').is_some_and(|(key, value)| {
                key.eq_ignore_ascii_case("cookie") && value.trim() == "session=example; mode=rpc"
            })
        }));
        send_torrent(&mut stream).await;
    };
    let (reply, ()) = timeout(WATCHDOG, async {
        tokio::join!(add(&rpc, &url, Some("session=example; mode=rpc")), server)
    })
    .await
    .expect("HTTP torrent add completed");
    assert_eq!(reply["result"], "success", "{reply}");
    assert_eq!(reply["arguments"]["torrent-added"]["name"], "x");
    daemon.stop().await;
}

#[tokio::test]
async fn torrent_add_rejects_cookies_containing_crlf() {
    let daemon = daemon_allowing_local_urls();
    let reply = add(
        &daemon.rpc(),
        "http://127.0.0.1:1/file.torrent",
        Some("session=example\r\nX-Injected: yes"),
    )
    .await;
    assert_eq!(reply["result"], "invalid metainfo Cookie header");
    assert_eq!(reply["arguments"], json!({}));
    daemon.stop().await;
}

#[tokio::test]
async fn torrent_add_reports_download_failure_without_request_secrets() {
    let daemon = TestDaemon::start();
    let reply = add(
        &daemon.rpc(),
        "http://127.0.0.1:1/file.torrent?passkey=private-query",
        Some("session=private-cookie"),
    )
    .await;
    assert_eq!(
        reply["result"],
        "Could not download the torrent: metainfo destination blocked by address policy",
    );
    assert_eq!(reply["arguments"], json!({}));
    daemon.stop().await;
}

#[tokio::test]
async fn torrent_add_follows_a_magnet_redirect() {
    let (listener, url) = listener().await;
    let daemon = daemon_allowing_local_urls();
    let rpc = daemon.rpc();
    let server = async {
        let (mut stream, _) = receive_request(&listener).await;
        let redirect = format!(
            "HTTP/1.1 302 Found\r\nLocation: magnet:?xt=urn:btih:{MAGNET_HASH}&dn=redirected\r\nContent-Length: 0\r\n\r\n",
        );
        stream.write_all(redirect.as_bytes()).await.unwrap();
    };
    let (reply, ()) = timeout(WATCHDOG, async {
        tokio::join!(add(&rpc, &url, None), server)
    })
    .await
    .expect("redirected magnet add completed");
    assert_eq!(reply["result"], "success", "{reply}");
    let added = &reply["arguments"]["torrent-added"];
    assert_eq!(added["hashString"], MAGNET_HASH);
    assert_eq!(added["name"], "redirected");
    daemon.stop().await;
}

#[tokio::test]
async fn renamed_root_url_add_and_magnet_redirect() {
    let daemon = daemon_allowing_local_urls();
    let rpc = daemon.rpc();
    for redirect in [false, true] {
        let (listener, url) = listener().await;
        let server = async {
            let (mut stream, _) = receive_request(&listener).await;
            if redirect {
                let reply = format!(
                    "HTTP/1.1 302 Found\r\nLocation: magnet:?xt=urn:btih:{MAGNET_HASH}\r\nContent-Length: 0\r\n\r\n"
                );
                stream.write_all(reply.as_bytes()).await.unwrap();
            } else {
                let bytes = super::renamed_root_tests::torrent();
                let headers = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    bytes.len(),
                );
                stream.write_all(headers.as_bytes()).await.unwrap();
                stream.write_all(&bytes).await.unwrap();
            }
        };
        let add = rpc.handle(json!({"method": "torrent-add", "arguments": {
            "filename": url, "paused": true, "nt-root-name": "Existing folder"
        }}));
        let (reply, ()) = timeout(WATCHDOG, async { tokio::join!(add, server) })
            .await
            .unwrap();
        if redirect {
            assert_eq!(
                reply["result"],
                "nt-root-name requires torrent metainfo, not a magnet"
            );
        } else {
            assert_eq!(reply["result"], "success", "{reply}");
            let reply = rpc
                .handle(json!({"method": "torrent-get", "arguments": {
                    "ids": [reply["arguments"]["torrent-added"]["id"]], "fields": ["files"]
                }}))
                .await;
            assert_eq!(
                reply["arguments"]["torrents"][0]["files"][0]["name"],
                "Existing folder/x.bin"
            );
        }
    }
    daemon.stop().await;
}

#[tokio::test]
async fn url_add_preserves_label_destination() {
    let daemon = daemon_allowing_local_urls();
    let rpc = daemon.rpc();
    let label_dir = daemon.download_dir().join("tv");
    crate::rpc::session::apply(
        daemon.context(),
        ntweb::SessionSettings {
            label_definitions: Some(vec![ntops::LabelDefinition {
                name: "TV".into(),
                download_dir: Some(label_dir.clone()),
            }]),
            ..ntweb::SessionSettings::default()
        },
    )
    .await
    .unwrap();

    for (redirect, manual) in [
        (false, None),
        (true, Some(daemon.download_dir().join("manual"))),
    ] {
        let (listener, url) = listener().await;
        let server = async {
            let (mut stream, _) = receive_request(&listener).await;
            if redirect {
                let reply = format!(
                    "HTTP/1.1 302 Found\r\nLocation: magnet:?xt=urn:btih:{MAGNET_HASH}\r\nContent-Length: 0\r\n\r\n"
                );
                stream.write_all(reply.as_bytes()).await.unwrap();
            } else {
                send_torrent(&mut stream).await;
            }
        };
        let mut args = json!({"filename": url, "labels": ["tv"], "paused": true});
        if let Some(path) = &manual {
            args["download-dir"] = json!(path);
        }
        let add = rpc.handle(json!({"method": "torrent-add", "arguments": args}));
        let (reply, ()) = timeout(WATCHDOG, async { tokio::join!(add, server) })
            .await
            .unwrap();
        assert_eq!(reply["result"], "success", "{reply}");
        let reply = rpc.handle(json!({"method": "torrent-get", "arguments": {
            "ids": [reply["arguments"]["torrent-added"]["id"]], "fields": ["downloadDir", "labels"]
        }})).await;
        assert_eq!(reply["result"], "success", "{reply}");
        assert_eq!(
            reply["arguments"]["torrents"][0],
            json!({
                "downloadDir": manual.as_ref().unwrap_or(&label_dir), "labels": ["tv"]
            })
        );
    }
    daemon.stop().await;
}

#[tokio::test]
async fn torrent_add_keeps_the_edit_worker_available_during_a_stalled_fetch() {
    let (listener, url) = listener().await;
    let daemon = daemon_allowing_local_urls();
    let rpc = daemon.rpc();
    let existing = add(&rpc, &format!("magnet:?xt=urn:btih:{MAGNET_HASH}"), None).await;
    assert_eq!(existing["result"], "success", "{existing}");
    let id = existing["arguments"]["torrent-added"]["id"]
        .as_u64()
        .unwrap();
    let server = async {
        let (mut stream, _) = receive_request(&listener).await;
        let edit = rpc
            .handle(json!({"method": "torrent-set", "arguments": {
                "ids": [id], "labels": ["edited"],
            }}))
            .await;
        assert_eq!(edit["result"], "success", "{edit}");
        send_torrent(&mut stream).await;
    };
    let (reply, ()) = timeout(WATCHDOG, async {
        tokio::join!(add(&rpc, &url, None), server)
    })
    .await
    .expect("edit finished before the server released the torrent response");
    assert_eq!(reply["result"], "success", "{reply}");
    daemon.stop().await;
}
