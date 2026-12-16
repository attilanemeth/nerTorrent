//! HTTP replay harness for a temporary daemon with discovery disabled.

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use http_body_util::{BodyExt as _, Full};
use hyper::Request;
use hyper::body::Bytes;
use nt_engine::{Engine, EngineConfig, EngineSettings, ProxyKind, ProxySettings};
use ntdaemon::config::Config;
use ntdaemon::http::{self, HttpState};
use ntdaemon::rpc::{Context, Rpc};
use ntdaemon::state::{self, LiveSettings};
use serde_json::Value;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;

pub struct Response {
    pub status: u16,
    headers: Vec<(String, String)>,
    body: String,
}

impl Response {
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }

    pub fn json(&self) -> Value {
        serde_json::from_str(&self.body).expect("JSON body")
    }
}

/// One HTTP/1.1 request on a fresh connection (`Connection: close`).
async fn send(
    addr: SocketAddr,
    method: &str,
    path: &str,
    headers: &[(&str, String)],
    body: &str,
) -> Response {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let mut req = format!("{method} {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n");
    for (k, v) in headers {
        req.push_str(&format!("{k}: {v}\r\n"));
    }
    req.push_str(&format!("Content-Length: {}\r\n\r\n{body}", body.len()));
    stream.write_all(req.as_bytes()).await.unwrap();
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).await.unwrap();
    let text = String::from_utf8(raw).unwrap();
    let (head, body) = text.split_once("\r\n\r\n").expect("header end");
    let mut lines = head.split("\r\n");
    let status = lines
        .next()
        .and_then(|l| l.split(' ').nth(1))
        .and_then(|s| s.parse().ok())
        .expect("status line");
    let headers = lines
        .filter_map(|l| l.split_once(':'))
        .map(|(k, v)| (k.trim().to_owned(), v.trim().to_owned()))
        .collect();
    Response {
        status,
        headers,
        body: body.to_owned(),
    }
}

pub struct Daemon {
    pub state_dir: PathBuf,
    pub download_dir: PathBuf,
    transport: Transport,
    ctx: Arc<Context>,
    dir: tempfile::TempDir,
}

enum Transport {
    Loopback {
        addr: SocketAddr,
        stop: oneshot::Sender<()>,
        server: tokio::task::JoinHandle<()>,
    },
    InProcess(Arc<HttpState>),
}

fn parse_config(dir: &Path, rpc_extra: &str) -> Config {
    let text = format!(
        "state_dir = {:?}\ndownload_dir = {:?}\n[rpc]\nbind = \"127.0.0.1:0\"\n{rpc_extra}\n",
        dir.join("state").to_str().unwrap(),
        dir.join("dl").to_str().unwrap()
    );
    let config = Config::parse(&text, None).unwrap();
    config.validate(None).unwrap();
    config.prepare().unwrap();
    config
}

pub async fn start(rpc_extra: &str) -> Daemon {
    start_with(tempfile::tempdir().unwrap(), rpc_extra, false).await
}

/// Exercise the same HTTP handler and real engine where socket binds are unavailable.
pub async fn start_in_process(rpc_extra: &str) -> Daemon {
    start_in_process_from(tempfile::tempdir().unwrap(), rpc_extra).await
}

pub async fn start_in_process_from(dir: tempfile::TempDir, rpc_extra: &str) -> Daemon {
    start_with(dir, rpc_extra, true).await
}

async fn start_with(dir: tempfile::TempDir, rpc_extra: &str, in_process: bool) -> Daemon {
    start_with_engine(dir, rpc_extra, in_process, |config| {
        Engine::start(config).unwrap()
    })
    .await
}

pub async fn start_with_engine(
    dir: tempfile::TempDir,
    rpc_extra: &str,
    in_process: bool,
    start_engine: impl FnOnce(EngineConfig) -> Engine,
) -> Daemon {
    let mut config = parse_config(dir.path(), rpc_extra);
    config.engine = EngineSettings {
        listen_port: 0,
        enable_portmap: false,
        enable_dht: false,
        enable_lsd: false,
        enable_trackers: false,
        worker_threads: Some(2),
        ..EngineSettings::default()
    };
    if in_process {
        // The engine requires a proxy address to disable its listener. There are no
        // trackers or peer endpoints, so nothing connects to this address.
        config.engine.proxy = ProxySettings {
            kind: ProxyKind::Socks5,
            host: "127.0.0.1".to_owned(),
            port: 1,
            force_proxy: true,
            ..ProxySettings::default()
        };
    }
    let engine = Arc::new(start_engine(EngineConfig {
        state_dir: config.state_dir.clone(),
        settings: config.engine.clone(),
    }));
    let live: LiveSettings = state::load(&state::path(&config.state_dir))
        .unwrap()
        .unwrap_or_default();
    state::apply_session_settings(&engine, live.session_settings(&config.engine))
        .await
        .unwrap();
    let ctx = Context::new(
        engine,
        config.engine.clone(),
        config.state_dir.clone(),
        config.download_dir.clone(),
        config.web.allowed_dirs.clone(),
        live,
    );
    ctx.start_speed_scheduler().await;
    let rpc = Rpc::new(Arc::clone(&ctx));
    rpc.warm_torrent_cache().await;
    let state = HttpState::from_config(rpc, &config);
    let transport = if in_process {
        Transport::InProcess(state)
    } else {
        let listener = TcpListener::bind(config.rpc.bind).await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (stop, stopped) = oneshot::channel::<()>();
        let server = tokio::spawn(async move {
            http::serve(listener, state, async {
                let _ = stopped.await;
            })
            .await
            .unwrap();
        });
        Transport::Loopback { addr, stop, server }
    };
    Daemon {
        transport,
        state_dir: config.state_dir,
        download_dir: config.download_dir,
        ctx,
        dir,
    }
}

impl Daemon {
    pub fn addr(&self) -> SocketAddr {
        let Transport::Loopback { addr, .. } = &self.transport else {
            panic!("this daemon has no loopback listener");
        };
        *addr
    }

    pub async fn request(
        &self,
        method: &str,
        path: &str,
        headers: &[(&str, String)],
        body: &str,
    ) -> Response {
        match &self.transport {
            Transport::Loopback { .. } => send(self.addr(), method, path, headers, body).await,
            Transport::InProcess(state) => {
                let mut request = Request::builder()
                    .method(method)
                    .uri(path)
                    .header("host", "127.0.0.1");
                for (name, value) in headers {
                    request = request.header(*name, value);
                }
                let request = request
                    .body(Full::new(Bytes::copy_from_slice(body.as_bytes())))
                    .unwrap();
                let response = state
                    .handle(std::net::Ipv4Addr::LOCALHOST.into(), request)
                    .await;
                let (parts, body) = response.into_parts();
                Response {
                    status: parts.status.as_u16(),
                    headers: parts
                        .headers
                        .iter()
                        .map(|(name, value)| (name.to_string(), value.to_str().unwrap().to_owned()))
                        .collect(),
                    body: String::from_utf8(body.collect().await.unwrap().to_bytes().to_vec())
                        .unwrap(),
                }
            }
        }
    }

    pub async fn shutdown(self) {
        self.stop().await;
    }

    pub async fn stop(self) -> tempfile::TempDir {
        if let Transport::Loopback { stop, server, .. } = self.transport {
            let _ = stop.send(());
            tokio::time::timeout(Duration::from_secs(10), server)
                .await
                .expect("server stops in time")
                .unwrap();
        }
        self.ctx.stop_speed_scheduler().await;
        self.ctx.drain_settings_writes().await;
        self.ctx.engine.shutdown().await;
        self.dir
    }
}
