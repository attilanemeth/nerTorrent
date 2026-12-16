//! Loopback HTTP/1 listener and the verified-reader adapter.

use std::convert::Infallible;
use std::net::{IpAddr, Ipv4Addr};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use hyper::body::Incoming;
use hyper::header::{
    ACCEPT_RANGES, ALLOW, CACHE_CONTROL, CONTENT_LENGTH, CONTENT_RANGE, CONTENT_TYPE, HeaderValue,
    RETRY_AFTER,
};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{HeaderMap, Request, Response, StatusCode};
use hyper_util::rt::{TokioIo, TokioTimer};
use nt_api::command::{CommandErrorCode, StreamingRange};
use nt_api::read::{ReadError, ReadMode};
use nt_api::snapshot::TorrentState;
use nt_engine::VerifiedReader;
use ntweb::{HEADER_READ_TIMEOUT, WriteDeadline};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpListener;
use tokio::sync::{oneshot, watch};
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::{Instant, sleep, timeout_at};

use super::body::{FIRST_BYTE, PlaybackBody, Progress};
use super::lanes::Lanes;
use super::registry::{GetPermit, Handle, Stream, WeakHandle};
use super::request::{self, Range, RangeError};
use super::{FlowStatus, PlaybackError, is_user_paused};

const MAX_CONNECTIONS: usize = 16;
const MAX_HEADER_BYTES: usize = 16 * 1024;

pub(super) struct Listener {
    task: JoinHandle<()>,
    stop: Option<oneshot::Sender<()>>,
    port: u16,
}

impl Listener {
    pub async fn start(registry: WeakHandle, lanes: Arc<Lanes>) -> Result<Self, PlaybackError> {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .map_err(|_| PlaybackError::Listener)?;
        let port = listener
            .local_addr()
            .map_err(|_| PlaybackError::Listener)?
            .port();
        let (stop, shutdown) = oneshot::channel();
        let task = tokio::spawn(serve(listener, port, registry, lanes, shutdown));
        Ok(Self {
            task,
            stop: Some(stop),
            port,
        })
    }

    pub fn port(&self) -> u16 {
        self.port
    }

    pub fn is_finished(&self) -> bool {
        self.task.is_finished()
    }

    pub async fn stop(mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        let _ = (&mut self.task).await;
    }
}

impl Drop for Listener {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn serve(
    listener: TcpListener,
    port: u16,
    registry: WeakHandle,
    lanes: Arc<Lanes>,
    mut shutdown: oneshot::Receiver<()>,
) {
    let host: Arc<str> = format!("127.0.0.1:{port}").into();
    let mut connections = JoinSet::new();
    loop {
        tokio::select! {
            biased;
            _ = &mut shutdown => break,
            _ = connections.join_next(), if !connections.is_empty() => {}
            socket = listener.accept() => {
                let (socket, peer) = match socket {
                    Ok(socket) => socket,
                    Err(_) => {
                        sleep(Duration::from_millis(100)).await;
                        continue;
                    }
                };
                if connections.len() < MAX_CONNECTIONS && peer.ip().is_loopback() {
                    connections.spawn(connection(socket, peer.ip(), Arc::clone(&host), registry.clone(), Arc::clone(&lanes)));
                }
            }
        }
    }
    drop(listener);
    connections.shutdown().await;
}

pub(super) async fn connection(
    socket: impl AsyncRead + AsyncWrite + Unpin,
    ip: IpAddr,
    host: Arc<str>,
    registry: WeakHandle,
    lanes: Arc<Lanes>,
) {
    let (active, stream) = oneshot::channel::<watch::Receiver<bool>>();
    // Keep-alive is disabled, so each driver serves at most one request.
    let active = std::cell::Cell::new(Some(active));
    let service = service_fn(move |request: Request<Incoming>| {
        let active = active.take();
        let registry = registry.upgrade();
        let host = Arc::clone(&host);
        let lanes = Arc::clone(&lanes);
        async move {
            let response = match registry {
                Some(registry) => dispatch(ip, &host, request, registry, lanes, active).await,
                None => response(StatusCode::NOT_FOUND),
            };
            Ok::<_, Infallible>(response)
        }
    });

    let drive = http1::Builder::new()
        .keep_alive(false)
        .timer(TokioTimer::new())
        .header_read_timeout(HEADER_READ_TIMEOUT)
        .max_header_size(MAX_HEADER_BYTES)
        .max_buf_size(MAX_HEADER_BYTES)
        .writev(true)
        .serve_connection(TokioIo::new(WriteDeadline::new(socket)), service);
    let cancel = async {
        if let Ok(mut stopped) = stream.await {
            let _ = stopped.wait_for(|stopped| *stopped).await;
        } else {
            std::future::pending::<()>().await;
        }
    };
    tokio::select! {
        biased;
        () = cancel => {}
        _ = drive => {}
    }
}

type Reply = Response<PlaybackBody>;

async fn dispatch(
    ip: IpAddr,
    host: &str,
    request: Request<Incoming>,
    registry: Handle,
    lanes: Arc<Lanes>,
    active: Option<oneshot::Sender<watch::Receiver<bool>>>,
) -> Reply {
    let (parts, _) = request.into_parts();
    let route = match request::route(
        ip.is_loopback(),
        host,
        &parts.method,
        &parts.uri,
        &parts.headers,
    ) {
        Ok(route) => route,
        Err(status) => {
            let mut reply = response(status);
            if status == StatusCode::METHOD_NOT_ALLOWED {
                reply
                    .headers_mut()
                    .insert(ALLOW, HeaderValue::from_static("GET, HEAD"));
            }
            return reply;
        }
    };
    let Some(stream) = registry
        .lookup(route.token.to_owned(), route.extension.to_owned())
        .await
    else {
        return response(StatusCode::NOT_FOUND);
    };
    let total = stream.length;
    let deadline = Instant::now() + FIRST_BYTE;
    let attempt = Arc::new(AtomicU64::new(0));
    let lane_attempt = Arc::clone(&attempt);
    let lane_stream = Arc::clone(&stream);
    let lane_registry = registry.clone();
    let mut stopped = stream.stopped.clone();
    let (connected, disconnected) = oneshot::channel();
    let head = route.head;
    let work = lanes.run(stream.key, async move {
        open(
            lane_stream,
            lane_registry,
            parts.headers,
            head,
            lane_attempt,
            disconnected,
        )
        .await
    });
    let opened = tokio::select! {
        biased;
        _ = stopped.wait_for(|stopped| *stopped) => return response(StatusCode::NOT_FOUND),
        result = timeout_at(deadline, work) => match result {
            Ok(Some(result)) => result,
            Ok(None) => Err(Rejection::Read(ReadError::EngineStopped)),
            Err(_) => Err(Rejection::Timeout),
        },
    };
    drop(connected);
    let progress = Progress {
        stream: Arc::clone(&stream),
        registry,
        attempt: attempt.load(Ordering::Acquire),
    };
    match opened {
        Ok(Opened::Head) => media_reply(&stream, Range::Full, PlaybackBody::empty()),
        Ok(Opened::Get {
            reader,
            range,
            permit,
        }) => {
            let length = match range {
                Range::Full => total,
                Range::Partial { len, .. } => len,
            };
            match PlaybackBody::start(reader, length, permit, progress.clone(), deadline).await {
                Ok(body) => {
                    if let Some(active) = active {
                        let _ = active.send(stream.stopped.clone());
                    }
                    media_reply(&stream, range, body)
                }
                Err(error) => reject(Rejection::from(error), total, &progress).await,
            }
        }
        Err(error) => reject(error, total, &progress).await,
    }
}

// The bounded handoff carries the reader directly in the reply.
#[allow(clippy::large_enum_variant)]
enum Opened {
    Head,
    Get {
        reader: VerifiedReader,
        range: Range,
        permit: GetPermit,
    },
}

#[derive(Clone, Copy)]
pub(super) enum Rejection {
    InvalidRange,
    GetLimit,
    Read(ReadError),
    Timeout,
}

impl From<PlaybackError> for Rejection {
    fn from(error: PlaybackError) -> Self {
        match error {
            PlaybackError::Read(error) => Self::Read(error),
            PlaybackError::PieceTimeout => Self::Timeout,
            _ => Self::Read(ReadError::Io),
        }
    }
}

async fn open(
    stream: Arc<Stream>,
    registry: Handle,
    headers: HeaderMap,
    head: bool,
    attempt: Arc<AtomicU64>,
    mut disconnected: oneshot::Receiver<()>,
) -> Result<Opened, Rejection> {
    if *stream.stopped.borrow()
        || disconnected
            .try_recv()
            .is_err_and(|error| error == oneshot::error::TryRecvError::Closed)
    {
        return Err(Rejection::Read(ReadError::Stopped));
    }
    let engine = &stream.engine;
    let id = stream.key.id;
    let meta = engine
        .metainfo(id)
        .await
        .map_err(|error| {
            Rejection::Read(match error.code {
                CommandErrorCode::NotFound => ReadError::NotFound,
                CommandErrorCode::EngineStopped => ReadError::EngineStopped,
                _ => ReadError::Busy,
            })
        })?
        .ok_or(Rejection::Read(ReadError::NoMetadata))?;
    if meta.info_hash.to_string() != stream.info_hash {
        return Err(Rejection::Read(ReadError::NotFound));
    }
    let snapshot = engine.snapshot();
    let row = &snapshot
        .torrents
        .get(&id)
        .ok_or(Rejection::Read(ReadError::NotFound))?
        .row;
    if row.awaiting_file_selection || row.state == TorrentState::Moving {
        return Err(Rejection::Read(ReadError::Busy));
    }
    if row.state == TorrentState::Error {
        return Err(Rejection::Read(ReadError::StorageUnavailable));
    }
    if *stream.stopped.borrow() {
        return Err(Rejection::Read(ReadError::Stopped));
    }
    if head {
        stream.touch();
        return Ok(Opened::Head);
    }
    // Consent and the current paused state are checked by the same FIFO job that
    // opens and seeks. A later Pause cannot send its engine command in between.
    let paused = is_user_paused(row);
    if paused {
        registry
            .check_resume(stream.stream_id)
            .await
            .map_err(Rejection::Read)?;
    }
    let range = request::range(&headers, stream.length).map_err(|error| match error {
        RangeError::Malformed => Rejection::InvalidRange,
        RangeError::Unsatisfiable => Rejection::Read(ReadError::InvalidRange),
    })?;
    if disconnected
        .try_recv()
        .is_err_and(|error| error == oneshot::error::TryRecvError::Closed)
    {
        return Err(Rejection::Read(ReadError::Stopped));
    }
    let permit = stream.admit().ok_or(Rejection::GetLimit)?;
    let sequence = registry
        .begin(stream.stream_id, paused)
        .await
        .map_err(Rejection::Read)?;
    attempt.store(sequence, Ordering::Release);
    let mode = ReadMode::Playback {
        bytes_per_sec: stream.media.bytes_per_sec,
    };
    #[cfg(test)]
    {
        let gate = crate::lock(&stream.open_gate).take();
        if let Some(gate) = gate {
            gate.hold().await;
        }
    }
    if *stream.stopped.borrow()
        || disconnected
            .try_recv()
            .is_err_and(|error| error == oneshot::error::TryRecvError::Closed)
    {
        return Err(Rejection::Read(ReadError::Stopped));
    }
    let mut reader = engine
        .open_reader(id, stream.index, mode)
        .await
        .map_err(Rejection::Read)?;
    if *stream.stopped.borrow() {
        return Err(Rejection::Read(ReadError::Stopped));
    }
    if reader.file_len() != stream.length {
        return Err(Rejection::Read(ReadError::InvalidFile));
    }
    if let Range::Partial { offset, len } = range {
        reader
            .seek_range(StreamingRange { offset, len })
            .map_err(Rejection::Read)?;
    }
    Ok(Opened::Get {
        reader,
        range,
        permit,
    })
}

pub(super) async fn reject(rejection: Rejection, length: u64, progress: &Progress) -> Reply {
    let (status, error) = match rejection {
        Rejection::InvalidRange => (StatusCode::BAD_REQUEST, None),
        Rejection::GetLimit => (StatusCode::SERVICE_UNAVAILABLE, None),
        Rejection::Timeout => (
            StatusCode::SERVICE_UNAVAILABLE,
            Some(PlaybackError::PieceTimeout),
        ),
        Rejection::Read(error) => (read_status(error), Some(PlaybackError::Read(error))),
    };
    if let Some(error) = error
        && progress.attempt != 0
    {
        progress.report(FlowStatus::Error(error)).await;
    }
    let mut reply = response(status);
    if status == StatusCode::RANGE_NOT_SATISFIABLE {
        insert_range(&mut reply, &format!("bytes */{length}"));
    }
    if matches!(rejection, Rejection::Timeout) {
        reply
            .headers_mut()
            .insert(RETRY_AFTER, HeaderValue::from_static("2"));
    }
    reply
}

fn read_status(error: ReadError) -> StatusCode {
    match error {
        ReadError::NotFound | ReadError::InvalidFile | ReadError::Stopped => StatusCode::NOT_FOUND,
        ReadError::InvalidRange => StatusCode::RANGE_NOT_SATISFIABLE,
        ReadError::Skipped | ReadError::Paused | ReadError::Superseded => StatusCode::CONFLICT,
        ReadError::Busy
        | ReadError::Queued
        | ReadError::NoMetadata
        | ReadError::StorageUnavailable
        | ReadError::EngineStopped => StatusCode::SERVICE_UNAVAILABLE,
        _ => StatusCode::INTERNAL_SERVER_ERROR,
    }
}

fn response(status: StatusCode) -> Reply {
    let mut reply = Response::new(PlaybackBody::empty());
    *reply.status_mut() = status;
    let headers = reply.headers_mut();
    for (name, value) in [
        (ACCEPT_RANGES.as_str(), "bytes"),
        (CACHE_CONTROL.as_str(), "no-store"),
        ("x-content-type-options", "nosniff"),
        ("cross-origin-resource-policy", "same-origin"),
        ("referrer-policy", "no-referrer"),
    ] {
        headers.insert(name, HeaderValue::from_static(value));
    }
    reply
}

fn media_reply(stream: &Stream, range: Range, body: PlaybackBody) -> Reply {
    let mut reply = response(StatusCode::OK);
    let len = match range {
        Range::Full => stream.length,
        Range::Partial { offset, len } => {
            *reply.status_mut() = StatusCode::PARTIAL_CONTENT;
            insert_range(
                &mut reply,
                &format!("bytes {offset}-{}/{}", offset + (len - 1), stream.length),
            );
            len
        }
    };
    reply
        .headers_mut()
        .insert(CONTENT_LENGTH, HeaderValue::from(len));
    reply
        .headers_mut()
        .insert(CONTENT_TYPE, HeaderValue::from_static(stream.media.mime));
    *reply.body_mut() = body;
    reply
}

fn insert_range(reply: &mut Reply, value: &str) {
    if let Ok(value) = HeaderValue::from_str(value) {
        reply.headers_mut().insert(CONTENT_RANGE, value);
    }
}
