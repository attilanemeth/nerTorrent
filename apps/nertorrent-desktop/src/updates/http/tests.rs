use std::{
    future::{Future, ready},
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};

use hyper::body::{Body, Bytes, Frame, SizeHint};
use serde_json::json;
use tauri::{App, test::MockRuntime};
use tauri_plugin_updater::UpdaterExt as _;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::{mpsc, oneshot},
    time::timeout,
};
use tokio_rustls::{
    TlsAcceptor,
    rustls::{ServerConfig, pki_types::PrivatePkcs8KeyDer},
    server::TlsStream,
};

use super::*;
use crate::updates::{restore_offer, updater_config};

const PAYLOAD: &[u8] = include_bytes!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../tools/updater-sigcheck/fixtures/payload.txt"
));
const PUBLIC_KEY: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../tools/updater-sigcheck/fixtures/key-a.pub"
));
const SIGNATURE: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../tools/updater-sigcheck/fixtures/stable/nertorrent_1.2.3_x64.msi.sig"
));
const MISSING_VERSION: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../tools/updater-sigcheck/fixtures/invalid/no-version.sig"
));
const WRONG_VERSION: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../tools/updater-sigcheck/fixtures/invalid/wrong-version.sig"
));
const VERSION: &str = "1.2.3";
const INSTALLED_VERSION: &str = "1.0.0-rc.1+build.7";
const TEMPLATED_PATH: &str = concat!(
    "/updates/{{target}}/{{arch}}/{{current_version}}/{{bundle_type}}",
    "?target={{target}}&arch={{arch}}&version={{current_version}}&bundle={{bundle_type}}",
    "&encoded=%7B%7Bcurrent_version%7D%7D&channel=beta%2Btest",
);
const FIXTURE_URL: &str = "https://updates.example.test/latest.json";
// Distinct from the running app's ordinary OS/arch selectors on every test platform.
const FALLBACK: &str = "linux-fixture-appimage";
const CHUNKED: &[u8] =
    b"HTTP/1.1 200 OK\r\nConnection: close\r\nTransfer-Encoding: chunked\r\n\r\n";

fn app(endpoint: &str) -> App<MockRuntime> {
    let mut context = tauri::test::mock_context(tauri::test::noop_assets());
    context.config_mut().plugins.0.insert(
        "updater".into(),
        json!({"pubkey": PUBLIC_KEY, "endpoints": [endpoint]}),
    );
    tauri::test::mock_builder()
        .plugin(tauri_plugin_updater::Builder::new().build())
        .build(context)
        .unwrap()
}

fn restore(
    app: &App<MockRuntime>,
    manifest: Value,
    target: Option<&str>,
) -> Result<Option<Update>> {
    restore_offer(app.updater_builder(), manifest, target)
}

fn dynamic_manifest(version: &str, url: &str, signature: &str) -> Value {
    json!({"version": version, "url": url, "signature": signature})
}

fn appimage_manifest(url: &str) -> Value {
    json!({
        "version": VERSION,
        "platforms": { (FALLBACK): {"url": url, "signature": SIGNATURE} }
    })
}

fn fixture_update(url: &str, signature: &str) -> Update {
    restore(&app(url), dynamic_manifest(VERSION, url, signature), None)
        .unwrap()
        .unwrap()
}

fn assert_size_error<T>(result: Result<T>, limit: usize) {
    assert!(
        matches!(result, Err(Error::Io(ref error))
            if error.kind() == io::ErrorKind::InvalidData
                && error.to_string() == format!("update response exceeds {limit} bytes")),
        "expected the size error at {limit} bytes, got {:?}",
        result.err()
    );
}

async fn watchdog<T>(work: impl Future<Output = T>) -> T {
    timeout(Duration::from_secs(10), work)
        .await
        .expect("update operation stalled")
}

fn expected_request_target() -> String {
    let (target, bundle) = match std::env::consts::OS {
        "macos" => ("darwin", "app"),
        os => (os, "unknown"),
    };
    let arch = match std::env::consts::ARCH {
        "x86" => "i686",
        "arm" => "armv7",
        arch => arch,
    };
    let version = "1.0.0-rc.1%2Bbuild.7";
    format!(
        "/updates/{target}/{arch}/{version}/{bundle}?target={target}&arch={arch}&version={version}&bundle={bundle}&encoded={version}&channel=beta%2Btest"
    )
}

#[test]
fn manifest_endpoint_expands_tauri_placeholders_in_path_and_query() {
    let base = Url::parse(FIXTURE_URL).unwrap();
    let endpoint = base.join(TEMPLATED_PATH).unwrap();
    assert_eq!(
        manifest_endpoint(&endpoint, INSTALLED_VERSION, None).unwrap(),
        base.join(&expected_request_target()).unwrap()
    );
}

struct HttpsServer {
    listener: TcpListener,
    acceptor: TlsAcceptor,
}

impl HttpsServer {
    async fn start() -> (Self, Client, Url) {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        let mut ca = rcgen::CertificateParams::default();
        ca.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        ca.distinguished_name
            .push(rcgen::DnType::CommonName, "nertorrent updater test CA");
        ca.key_usages.push(rcgen::KeyUsagePurpose::KeyCertSign);
        let ca =
            rcgen::CertifiedIssuer::self_signed(ca, rcgen::KeyPair::generate().unwrap()).unwrap();
        let key = rcgen::KeyPair::generate().unwrap();
        let cert = rcgen::CertificateParams::new(vec!["127.0.0.1".into()])
            .unwrap()
            .signed_by(&key, &ca)
            .unwrap();
        let tls = ServerConfig::builder()
            .with_no_client_auth()
            .with_single_cert(
                vec![cert.der().clone()],
                PrivatePkcs8KeyDer::from(key.serialize_der()).into(),
            )
            .unwrap();
        let root = reqwest::Certificate::from_der(ca.der().as_ref()).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("https://{}/beta.json", listener.local_addr().unwrap())
            .parse()
            .unwrap();
        let client =
            blocking(move || Ok(client_builder().no_proxy().tls_certs_only([root]).build()?))
                .await
                .unwrap();
        (
            Self {
                listener,
                acceptor: TlsAcceptor::from(Arc::new(tls)),
            },
            client,
            endpoint,
        )
    }

    async fn accept(&self, path: &str, accept: &str) -> TlsStream<TcpStream> {
        let (socket, _) = self.listener.accept().await.unwrap();
        let mut stream = self.acceptor.accept(socket).await.unwrap();
        let mut request = Vec::new();
        while !request.ends_with(b"\r\n\r\n") {
            assert!(request.len() < 4096, "oversized test request");
            request.push(stream.read_u8().await.unwrap());
        }
        let request = String::from_utf8(request).unwrap();
        let request_line = request.lines().next().unwrap();
        assert_eq!(request_line, format!("GET {path} HTTP/1.1"));
        let headers = request[request_line.len()..].to_ascii_lowercase();
        assert!(headers.contains(&format!("\r\naccept: {accept}\r\n")));
        assert!(headers.contains(&format!("\r\nuser-agent: {USER_AGENT}\r\n")));
        stream
    }
}

async fn chunk(stream: &mut TlsStream<TcpStream>, bytes: &[u8]) {
    stream
        .write_all(format!("{:x}\r\n", bytes.len()).as_bytes())
        .await
        .unwrap();
    stream.write_all(bytes).await.unwrap();
    stream.write_all(b"\r\n").await.unwrap();
    stream.flush().await.unwrap();
}

#[tokio::test]
async fn https_manifest_requests_expanded_tauri_endpoint() {
    let (server, client, endpoint) = HttpsServer::start().await;
    let endpoint = endpoint.join(TEMPLATED_PATH).unwrap();
    let app = app(endpoint.as_str());
    let endpoints = updater_config(app.config()).unwrap().endpoints;
    let server = tokio::spawn(async move {
        let mut stream = server
            .accept(&expected_request_target(), "application/json")
            .await;
        stream
            .write_all(b"HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
        stream.shutdown().await.unwrap();
    });
    let result = watchdog(fetch_offer(
        |url| manifest_request(&client, url),
        &endpoints,
        INSTALLED_VERSION,
        manifest::LIMIT,
        None,
        |_, _| async { panic!("204 has no manifest") },
    ))
    .await;
    server.await.unwrap();
    assert!(result.unwrap().is_none());
}

#[tokio::test]
async fn https_manifest_rejects_declared_size_before_body() {
    let (server, client, endpoint) = HttpsServer::start().await;
    let (release, hold) = oneshot::channel();
    let server = tokio::spawn(async move {
        let mut stream = server.accept("/beta.json", "application/json").await;
        stream
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\n")
            .await
            .unwrap();
        stream.flush().await.unwrap();
        hold.await.unwrap();
    });
    let result = watchdog(fetch_offer(
        |url| manifest_request(&client, url),
        &[endpoint],
        INSTALLED_VERSION,
        4,
        None,
        |_, _| async { panic!("oversized response reached release selection") },
    ))
    .await;
    assert_size_error(result, 4);
    release.send(()).unwrap();
    server.await.unwrap();
}

#[tokio::test]
async fn https_chunked_manifest_rejects_excess_and_retries_at_exact_limit() {
    let (server, client, endpoint) = HttpsServer::start().await;
    let app = app(endpoint.as_str());
    let endpoints = updater_config(app.config()).unwrap().endpoints;
    let manifest = dynamic_manifest(VERSION, endpoint.as_str(), SIGNATURE).to_string();
    let limit = manifest.len();
    let (release, hold) = oneshot::channel();
    let server = tokio::spawn(async move {
        let mut stream = server.accept("/beta.json", "application/json").await;
        stream.write_all(CHUNKED).await.unwrap();
        chunk(&mut stream, manifest.as_bytes()).await;
        chunk(&mut stream, b" ").await;
        hold.await.unwrap();
        drop(stream);

        let mut stream = server.accept("/beta.json", "application/json").await;
        stream.write_all(CHUNKED).await.unwrap();
        chunk(&mut stream, manifest.as_bytes()).await;
        stream.write_all(b"0\r\n\r\n").await.unwrap();
        stream.shutdown().await.unwrap();
    });
    let result = watchdog(fetch_offer(
        |url| manifest_request(&client, url),
        &endpoints,
        INSTALLED_VERSION,
        limit,
        None,
        |_, _| async { panic!("oversized response reached release selection") },
    ))
    .await;
    assert_size_error(result, limit);
    release.send(()).unwrap();
    let update = watchdog(fetch_offer(
        |url| manifest_request(&client, url),
        &endpoints,
        INSTALLED_VERSION,
        limit,
        None,
        |manifest, target| ready(restore(&app, manifest, target)),
    ))
    .await
    .unwrap()
    .unwrap();
    assert_eq!(update.version, VERSION);
    server.await.unwrap();
}

#[tokio::test]
async fn https_chunked_artifact_rejects_one_excess_byte_without_progress() {
    let (server, client, endpoint) = HttpsServer::start().await;
    let update = fixture_update(endpoint.as_str(), SIGNATURE);
    let (accepted, send_excess) = oneshot::channel();
    let (release, hold_eof) = oneshot::channel();
    let server = tokio::spawn(async move {
        let mut stream = server
            .accept("/beta.json", "application/octet-stream")
            .await;
        stream.write_all(CHUNKED).await.unwrap();
        chunk(&mut stream, PAYLOAD).await;
        send_excess.await.unwrap();
        chunk(&mut stream, b"!").await;
        hold_eof.await.unwrap();
        drop(stream);

        let mut stream = server
            .accept("/beta.json", "application/octet-stream")
            .await;
        stream.write_all(CHUNKED).await.unwrap();
        chunk(&mut stream, PAYLOAD).await;
        stream.write_all(b"0\r\n\r\n").await.unwrap();
        stream.shutdown().await.unwrap();
    });
    let mut accepted = Some(accepted);
    let mut progress = Vec::new();
    let result = watchdog(download(
        &client,
        &update,
        PAYLOAD.len(),
        |received, total| {
            progress.push((received, total));
            if received == PAYLOAD.len() as u64 {
                accepted.take().unwrap().send(()).unwrap();
            }
        },
    ))
    .await;
    // Transfer failure yields no verified bytes for the confirmation cache.
    assert_size_error(result, PAYLOAD.len());
    assert_eq!(progress.last(), Some(&(PAYLOAD.len() as u64, None)));
    release.send(()).unwrap();
    assert_eq!(
        watchdog(download(&client, &update, PAYLOAD.len(), |_, _| {}))
            .await
            .unwrap(),
        PAYLOAD
    );
    server.await.unwrap();
}

#[tokio::test]
async fn https_manifest_handles_no_update_and_reuses_manifest_for_appimage() {
    let (server, client, endpoint) = HttpsServer::start().await;
    let app = app(endpoint.as_str());
    let current = app.package_info().version.to_string();
    let current = json!({"version": current, "platforms": {}}).to_string();
    let fallback = appimage_manifest(endpoint.as_str()).to_string();
    let server = tokio::spawn(async move {
        let mut stream = server.accept("/beta.json", "application/json").await;
        stream
            .write_all(b"HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
        stream.shutdown().await.unwrap();
        for body in [current, fallback] {
            let mut stream = server.accept("/beta.json", "application/json").await;
            let response = format!(
                "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",
                body.len()
            );
            stream.write_all(response.as_bytes()).await.unwrap();
            stream.shutdown().await.unwrap();
        }
    });
    let endpoints = [endpoint];
    assert!(
        watchdog(fetch_offer(
            |url| manifest_request(&client, url),
            &endpoints,
            INSTALLED_VERSION,
            manifest::LIMIT,
            None,
            |_, _| async { panic!("204 has no manifest") }
        ))
        .await
        .unwrap()
        .is_none()
    );
    assert!(
        watchdog(fetch_offer(
            |url| manifest_request(&client, url),
            &endpoints,
            INSTALLED_VERSION,
            manifest::LIMIT,
            None,
            |manifest, target| ready(restore(&app, manifest, target))
        ))
        .await
        .unwrap()
        .is_none()
    );
    let update = watchdog(fetch_offer(
        |url| manifest_request(&client, url),
        &endpoints,
        INSTALLED_VERSION,
        manifest::LIMIT,
        Some(FALLBACK),
        |manifest, target| ready(restore(&app, manifest, target)),
    ))
    .await
    .unwrap()
    .unwrap();
    assert_eq!(update.target, FALLBACK);
    assert_eq!(update.download_url, endpoints[0]);
    server.await.unwrap();
}

// These fixtures also run in environments that prohibit loopback sockets. A stalled body
// exposes the same content-length hint and chunk boundaries to reqwest::Response::chunk().
struct StreamBody {
    frames: mpsc::Receiver<Bytes>,
    length: Option<u64>,
}

impl Body for StreamBody {
    type Data = Bytes;
    type Error = io::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<std::result::Result<Frame<Bytes>, io::Error>>> {
        self.frames
            .poll_recv(cx)
            .map(|item| item.map(|data| Ok(Frame::data(data))))
    }

    fn size_hint(&self) -> SizeHint {
        self.length
            .map_or_else(SizeHint::default, SizeHint::with_exact)
    }
}

fn streaming_response(length: Option<u64>) -> (mpsc::Sender<Bytes>, Response) {
    let (sender, frames) = mpsc::channel(2);
    let body = reqwest::Body::wrap(StreamBody { frames, length });
    (sender, hyper::Response::new(body).into())
}

#[tokio::test]
async fn declared_size_is_checked_before_polling_the_body() {
    let (_hold, response) = streaming_response(Some(5));
    assert_size_error(watchdog(read_manifest(response, 4)).await, 4);
}

#[tokio::test]
async fn manifest_stream_rejects_one_excess_byte_before_eof() {
    let (hold, response) = streaming_response(None);
    hold.send(Bytes::from_static(b"null")).await.unwrap();
    hold.send(Bytes::from_static(b" ")).await.unwrap();
    assert_size_error(watchdog(read_manifest(response, 4)).await, 4);

    let (sender, response) = streaming_response(None);
    sender.send(Bytes::from_static(b"null")).await.unwrap();
    drop(sender);
    assert_eq!(
        watchdog(read_manifest(response, 4)).await.unwrap(),
        Value::Null
    );
}

#[tokio::test]
async fn artifact_stream_rejects_one_excess_byte_before_verification() {
    let (hold, response) = streaming_response(None);
    hold.send(Bytes::from_static(PAYLOAD)).await.unwrap();
    let update = fixture_update(FIXTURE_URL, SIGNATURE);
    let mut progress = Vec::new();
    let result = watchdog(read_verified_artifact(
        response,
        &update,
        PAYLOAD.len(),
        |received, total| {
            progress.push((received, total));
            if received == PAYLOAD.len() as u64 {
                hold.try_send(Bytes::from_static(b"!")).unwrap();
            }
        },
    ))
    .await;
    assert_size_error(result, PAYLOAD.len());
    assert_eq!(progress, [(PAYLOAD.len() as u64, None)]);
}

#[tokio::test]
async fn desktop_verification_requires_a_matching_signed_version() {
    for signature in [SIGNATURE, MISSING_VERSION, WRONG_VERSION] {
        let update = fixture_update(FIXTURE_URL, signature);
        let (sender, response) = streaming_response(None);
        sender.send(Bytes::from_static(PAYLOAD)).await.unwrap();
        drop(sender);
        let result = watchdog(read_verified_artifact(
            response,
            &update,
            PAYLOAD.len(),
            |_, _| {},
        ))
        .await;
        match signature {
            SIGNATURE => assert_eq!(result.unwrap(), PAYLOAD),
            MISSING_VERSION => assert!(matches!(result, Err(Error::MissingSignedVersion))),
            _ => assert!(
                matches!(result, Err(Error::SignedVersionMismatch { signed, announced })
                    if signed == "1.2.2" && announced == VERSION)
            ),
        }
    }
}

#[tokio::test]
async fn current_version_and_appimage_fallback_use_tauri_selection() {
    let app = app(FIXTURE_URL);
    let current = json!({"version": app.package_info().version.to_string(), "platforms": {}});
    let manifest = appimage_manifest(FIXTURE_URL);
    for (body, expected_target) in [(current, None), (manifest, Some(FALLBACK))] {
        let mut response = Some(manifest_response(body));
        let update = fetch_offer(
            |url| {
                assert_eq!(url.as_str(), FIXTURE_URL);
                ready(Ok(response
                    .take()
                    .expect("manifest must only be fetched once")))
            },
            &[Url::parse(FIXTURE_URL).unwrap()],
            INSTALLED_VERSION,
            manifest::LIMIT,
            Some(FALLBACK),
            |manifest, target| ready(restore(&app, manifest, target)),
        )
        .await
        .unwrap();
        assert_eq!(
            update.as_ref().map(|update| update.target.as_str()),
            expected_target
        );
    }
}

fn manifest_response(body: Value) -> Response {
    hyper::Response::new(reqwest::Body::from(body.to_string())).into()
}

#[tokio::test]
async fn appimage_fallback_fetches_the_distinct_target_endpoint() {
    let endpoint = Url::parse("https://updates.example.test/updates/{{target}}").unwrap();
    let app = app(endpoint.as_str());
    let primary_target = match std::env::consts::OS {
        "macos" => "darwin",
        os => os,
    };
    let mut responses = [
        (
            format!("/updates/{primary_target}"),
            json!({"version": VERSION, "platforms": {}}),
        ),
        (
            format!("/updates/{FALLBACK}"),
            appimage_manifest(FIXTURE_URL),
        ),
    ]
    .into_iter();
    let update = fetch_offer(
        |url| {
            let (path, body) = responses.next().expect("unexpected manifest request");
            assert_eq!(url.path(), path);
            ready(Ok(manifest_response(body)))
        },
        &[endpoint],
        INSTALLED_VERSION,
        manifest::LIMIT,
        Some(FALLBACK),
        |manifest, target| ready(restore(&app, manifest, target)),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(update.target, FALLBACK);
    assert_eq!(update.download_url.as_str(), FIXTURE_URL);
    assert!(responses.next().is_none());
}

#[test]
fn shipped_config_requires_signed_versions() {
    let config: tauri::utils::config::Config =
        serde_json::from_str(include_str!("../../../tauri.conf.json")).unwrap();
    let updater: tauri_plugin_updater::Config =
        serde_json::from_value(config.plugins.0["updater"].clone()).unwrap();
    assert!(updater.require_signed_version);
}
