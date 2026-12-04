//! In-process HTTP/1.1 server with byte-range support for web-seed tests.

#![allow(clippy::unwrap_used)]

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

pub(super) struct Request {
    pub(super) path: String,
    pub(super) range: Option<(u64, u64)>,
}

pub(super) enum Reply {
    Http {
        status: u16,
        headers: Vec<(String, String)>,
        body: Vec<u8>,
    },
    /// Bytes written as they are, then the connection closes.
    Raw(Vec<u8>),
    /// Accept the request and never answer.
    Hang,
    /// Write the response prefix and leave the body unfinished.
    HangAfter(Vec<u8>),
    /// The inner reply once the flag is set.
    Until(Arc<AtomicBool>, Box<Reply>),
    /// Delay each response by a fixed duration.
    Delay(Duration, Box<Reply>),
}

/// Called with the index of the request (over all connections) and the request.
type Handler = Arc<dyn Fn(usize, &Request) -> Reply + Send + Sync>;

pub(super) struct Server {
    addr: SocketAddr,
    hits: Arc<AtomicUsize>,
}

impl Server {
    pub(super) async fn start(handler: Handler) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let hits = Arc::new(AtomicUsize::new(0));
        let h = Arc::clone(&hits);
        tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    return;
                };
                tokio::spawn(serve(stream, Arc::clone(&handler), Arc::clone(&h)));
            }
        });
        Self { addr, hits }
    }

    pub(super) fn hits(&self) -> usize {
        self.hits.load(Ordering::SeqCst)
    }

    pub(super) fn url(&self, path: &str) -> String {
        format!("http://{}{path}", self.addr)
    }
}

async fn serve(mut stream: TcpStream, handler: Handler, hits: Arc<AtomicUsize>) {
    let mut buf = Vec::new();
    loop {
        let end = loop {
            if let Some(i) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                break i + 4;
            }
            let mut chunk = [0u8; 4096];
            match stream.read(&mut chunk).await {
                Ok(0) | Err(_) => return,
                Ok(n) => buf.extend_from_slice(&chunk[..n]),
            }
        };
        let head = String::from_utf8_lossy(&buf[..end]).into_owned();
        buf.drain(..end);
        let mut lines = head.split("\r\n");
        let path = lines
            .next()
            .and_then(|l| l.split(' ').nth(1))
            .unwrap_or("/")
            .to_owned();
        let range = lines
            .filter_map(|l| l.split_once(':'))
            .find(|(k, _)| k.eq_ignore_ascii_case("range"))
            .and_then(|(_, v)| v.trim().strip_prefix("bytes="))
            .and_then(|v| v.split_once('-'))
            .and_then(|(a, b)| Some((a.parse().ok()?, b.parse().ok()?)));
        let n = hits.fetch_add(1, Ordering::SeqCst);
        let mut reply = handler(n, &Request { path, range });
        loop {
            reply = match reply {
                Reply::Until(flag, inner) => {
                    while !flag.load(Ordering::SeqCst) {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                    *inner
                }
                Reply::Delay(delay, inner) => {
                    tokio::time::sleep(delay).await;
                    *inner
                }
                _ => break,
            };
        }
        match reply {
            Reply::Until(..) | Reply::Delay(..) => return,
            Reply::Hang => std::future::pending::<()>().await,
            Reply::HangAfter(bytes) => {
                if stream.write_all(&bytes).await.is_ok() {
                    std::future::pending::<()>().await;
                }
                return;
            }
            Reply::Raw(bytes) => {
                let _ = stream.write_all(&bytes).await;
                return;
            }
            Reply::Http {
                status,
                headers,
                body,
            } => {
                let mut out = format!("HTTP/1.1 {status} X\r\nContent-Length: {}\r\n", body.len());
                for (k, v) in headers {
                    out.push_str(&format!("{k}: {v}\r\n"));
                }
                out.push_str("\r\n");
                let mut bytes = out.into_bytes();
                bytes.extend_from_slice(&body);
                if stream.write_all(&bytes).await.is_err() {
                    return;
                }
            }
        }
    }
}

/// What a correct server answers; `corrupt` flips one byte in every body.
pub(super) fn honest(files: &HashMap<String, Vec<u8>>, req: &Request, corrupt: bool) -> Reply {
    let Some(file) = files.get(&req.path) else {
        return status(404);
    };
    let total = file.len() as u64;
    let (s, e) = req.range.unwrap_or((0, total.saturating_sub(1)));
    if s > e || e >= total {
        return status(416);
    }
    let mut body = file[s as usize..=e as usize].to_vec();
    if corrupt {
        body[0] ^= 0xff;
    }
    if req.range.is_some() {
        Reply::Http {
            status: 206,
            headers: vec![("Content-Range".into(), format!("bytes {s}-{e}/{total}"))],
            body,
        }
    } else {
        Reply::Http {
            status: 200,
            headers: Vec::new(),
            body,
        }
    }
}

pub(super) fn status(code: u16) -> Reply {
    Reply::Http {
        status: code,
        headers: Vec::new(),
        body: Vec::new(),
    }
}
