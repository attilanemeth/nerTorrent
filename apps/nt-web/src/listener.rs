//! Shared HTTP/1 transport for the standalone web service and the daemon.

use std::cell::Cell;
use std::convert::Infallible;
use std::future::{Future, pending, poll_fn};
use std::io::{self, IoSlice};
use std::net::{IpAddr, SocketAddr};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::task::{Context, Poll};
use std::time::Duration;

use hyper::body::Incoming;
use hyper::http::Extensions;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Request, StatusCode};
use hyper_util::rt::{TokioIo, TokioTimer};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpListener;
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore, oneshot, watch};
use tokio::task::JoinSet;
use tokio::time::{Instant, Sleep, sleep, sleep_until, timeout};

use crate::{Reply, Web, error};

mod admission;

#[cfg(any(test, feature = "test-util"))]
pub mod test_util;

pub use admission::MAX_CONNECTIONS;
use admission::{Admission, Peer};

/// Bounds incomplete headers and idle HTTP keep-alive connections.
pub const HEADER_READ_TIMEOUT: Duration = Duration::from_secs(10);
// Give login flows time to finish while reclaiming slots from active pre-login keep-alives.
const UNAUTHENTICATED_LIFETIME: Duration = Duration::from_secs(30);
// Allow a batch of login-page assets while bounding pre-login reuse on each connection.
const UNAUTHENTICATED_REQUESTS: usize = 32;
// Cap the time an in-flight response can hold a slot after a pre-login limit.
const UNAUTHENTICATED_DRAIN_GRACE: Duration = Duration::from_secs(10);
// Reclaim slots from non-reading clients without timing out quiet SSE streams.
const WRITE_PROGRESS_TIMEOUT: Duration = Duration::from_secs(15);
/// In-flight requests get this long to finish at shutdown.
pub const SHUTDOWN_GRACE: Duration = Duration::from_secs(2);

/// Serves the web UI and API until shutdown, returning 404 for unowned paths.
/// Closes any remaining connections after the grace period, including event streams.
///
/// # Errors
/// Accept errors are logged and retried.
pub async fn serve(
    listener: TcpListener,
    web: Arc<Web>,
    shutdown: impl Future<Output = ()>,
) -> io::Result<()> {
    listen(
        |cx| listener.poll_accept(cx),
        shutdown,
        move |peer, request| {
            let web = Arc::clone(&web);
            async move {
                web.handle(peer, request)
                    .await
                    .unwrap_or_else(|| error(StatusCode::NOT_FOUND, "Not found."))
            }
        },
        true,
    )
    .await
}

/// Serves an HTTP dispatcher that mounts Web alongside other endpoints.
/// Dispatchers should call [`mark_authenticated`] after successful authentication.
/// After the grace period the caller retains control of the runtime and remaining tasks.
///
/// # Errors
/// Accept errors are logged and retried.
pub async fn serve_http<F>(
    listener: TcpListener,
    shutdown: impl Future<Output = ()>,
    dispatch: impl Fn(IpAddr, Request<Incoming>) -> F + Clone + Send + 'static,
) -> io::Result<()>
where
    F: Future<Output = Reply> + Send + 'static,
{
    listen(|cx| listener.poll_accept(cx), shutdown, dispatch, false).await
}

async fn listen<T, F>(
    mut accept: impl FnMut(&mut Context<'_>) -> Poll<io::Result<(T, SocketAddr)>>,
    shutdown: impl Future<Output = ()>,
    dispatch: impl Fn(IpAddr, Request<Incoming>) -> F + Clone + Send + 'static,
    abort_after_grace: bool,
) -> io::Result<()>
where
    T: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    F: Future<Output = Reply> + Send + 'static,
{
    let mut connections = JoinSet::new();
    let slots = Arc::new(Semaphore::new(MAX_CONNECTIONS));
    let admission = Arc::new(Mutex::new(Admission::default()));
    let (stop_tx, stop_rx) = watch::channel(false);
    tokio::pin!(shutdown);
    loop {
        let (stream, peer) = tokio::select! {
            biased;
            () = &mut shutdown => break,
            accepted = poll_fn(&mut accept) => match accepted {
                Ok(accepted) => accepted,
                Err(e) => {
                    tracing::warn!("accept failed: {e}");
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    continue;
                }
            },
        };
        let accepted_at = Instant::now();
        let Some(slot) = try_admit(&slots, &admission, peer.ip()) else {
            continue;
        };
        let dispatch = dispatch.clone();
        let stop = stop_rx.clone();
        let connection = async move {
            let result =
                serve_connection(stream, peer.ip(), &slot, accepted_at, stop, dispatch).await;
            if let Err(e) = result {
                tracing::debug!("connection from {peer}: {e}");
            }
        };
        if abort_after_grace {
            while connections.try_join_next().is_some() {}
            connections.spawn(connection);
        } else {
            tokio::spawn(connection);
        }
    }
    let _ = stop_tx.send(true);
    // Every connection returns its permit when it ends; holding all of them means idle.
    let all = u32::try_from(MAX_CONNECTIONS).unwrap_or(u32::MAX);
    if timeout(SHUTDOWN_GRACE, slots.acquire_many_owned(all))
        .await
        .is_err()
    {
        tracing::warn!("some connections were still busy after {SHUTDOWN_GRACE:?}");
    }
    connections.shutdown().await;
    Ok(())
}

struct Slot {
    remote: Option<(Arc<Mutex<Admission>>, IpAddr)>,
    authenticated: AtomicBool,
    _total: OwnedSemaphorePermit,
}

impl Drop for Slot {
    fn drop(&mut self) {
        if let Some((admission, key)) = &self.remote {
            admission
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .disconnect(*key, self.authenticated.load(Ordering::Relaxed));
        }
    }
}

fn try_admit(
    slots: &Arc<Semaphore>,
    admission: &Arc<Mutex<Admission>>,
    ip: IpAddr,
) -> Option<Arc<Slot>> {
    // Only the accept loop acquires slots during admission, so free slots can only
    // increase between this snapshot and the nonblocking acquisition.
    let free = slots.available_permits();
    if free == 0 {
        return None;
    }
    let total = Arc::clone(slots).try_acquire_owned().ok()?;
    let peer = Peer::from(ip);
    if !admission
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .admit(peer, free)
    {
        return None;
    }
    let remote = match peer {
        Peer::Loopback => None,
        Peer::Remote(key) => Some((Arc::clone(admission), key)),
    };
    Some(Arc::new(Slot {
        remote,
        authenticated: AtomicBool::new(false),
        _total: total,
    }))
}

// A retained request extension must not keep a disconnected peer's slots alive.
#[derive(Clone)]
struct ConnectionAuth(Weak<Slot>);

fn pre_login_slot(extensions: &Extensions) -> Option<Arc<Slot>> {
    extensions
        .get::<ConnectionAuth>()
        .and_then(|auth| auth.0.upgrade())
        .filter(|slot| !slot.authenticated.load(Ordering::Relaxed))
}

pub(super) fn has_pre_login_quota(extensions: &Extensions) -> bool {
    pre_login_slot(extensions).is_some()
}

/// Releases this connection's pre-login quota and limits after authentication succeeds.
/// Call only after a request has passed the dispatcher's authentication checks.
/// Requests without a listener marker, including loopback requests, are unaffected.
pub fn mark_authenticated(extensions: &Extensions) {
    if let Some(slot) = pre_login_slot(extensions)
        && let Some((admission, key)) = &slot.remote
    {
        let mut admission = admission.lock().unwrap_or_else(PoisonError::into_inner);
        if !slot.authenticated.swap(true, Ordering::Relaxed) {
            admission.authenticate(*key);
        }
    }
}

async fn serve_connection<T, F>(
    stream: T,
    ip: IpAddr,
    slot: &Arc<Slot>,
    accepted_at: Instant,
    mut stop: watch::Receiver<bool>,
    dispatch: impl Fn(IpAddr, Request<Incoming>) -> F,
) -> hyper::Result<()>
where
    T: AsyncRead + AsyncWrite + Unpin,
    F: Future<Output = Reply>,
{
    let remote = slot.remote.is_some();
    let requests = Cell::new(0);
    let (request_limit, request_deadline) = remote.then(oneshot::channel).unzip();
    let request_limit = Cell::new(request_limit);
    let response_ready = Notify::new();
    let draining = Notify::new();
    let notify_ready = &response_ready;
    let allow_response = &draining;
    let service = service_fn(move |mut request: Request<Incoming>| {
        let mut last_request = false;
        if remote && !slot.authenticated.load(Ordering::Relaxed) {
            request
                .extensions_mut()
                .insert(ConnectionAuth(Arc::downgrade(slot)));
            requests.set(requests.get() + 1);
            last_request = requests.get() == UNAUTHENTICATED_REQUESTS;
            if last_request && let Some(limit) = request_limit.take() {
                let _ = limit.send(Instant::now() + UNAUTHENTICATED_DRAIN_GRACE);
            }
        }
        let response = dispatch(ip, request);
        async move {
            let response = response.await;
            if last_request && !slot.authenticated.load(Ordering::Relaxed) {
                notify_ready.notify_one();
                // Let the driver disable keep-alive before Hyper can dispatch a
                // pipelined request. The current response is still in flight.
                allow_response.notified().await;
            }
            Ok::<_, Infallible>(response)
        }
    });
    let connection = http1::Builder::new()
        .timer(TokioTimer::new())
        .header_read_timeout(HEADER_READ_TIMEOUT)
        .serve_connection(TokioIo::new(WriteDeadline::new(stream)), service);
    tokio::pin!(connection);
    let request_timeout = async {
        if let Some(deadline) = request_deadline
            && let Ok(deadline) = deadline.await
        {
            sleep_until(deadline).await;
            if !slot.authenticated.load(Ordering::Relaxed) {
                return;
            }
        }
        pending::<()>().await;
    };
    let drive = async {
        let age_limit = tokio::select! {
            biased;
            _ = stop.wait_for(|stopping| *stopping) => false,
            () = async {
                sleep_until(accepted_at + UNAUTHENTICATED_LIFETIME).await;
                if slot.authenticated.load(Ordering::Relaxed) {
                    pending::<()>().await;
                }
            }, if remote => true,
            () = response_ready.notified(), if remote => false,
            result = connection.as_mut() => return result,
        };
        connection.as_mut().graceful_shutdown();
        draining.notify_one();
        if age_limit {
            timeout(UNAUTHENTICATED_DRAIN_GRACE, connection)
                .await
                .unwrap_or(Ok(()))
        } else {
            connection.await
        }
    };
    tokio::select! {
        biased;
        () = request_timeout, if remote => Ok(()),
        result = drive => result,
    }
}

/// Async transport adapter that bounds stalled writes, flushes and shutdown.
/// Idle responses do not start a deadline until the socket reports backpressure.
#[derive(Debug)]
pub struct WriteDeadline<T> {
    io: T,
    stalled: Option<Pin<Box<Sleep>>>,
}

impl<T> WriteDeadline<T> {
    /// Wraps an HTTP connection with the shared 15-second write progress deadline.
    pub fn new(io: T) -> Self {
        Self { io, stalled: None }
    }

    fn check<TOutput>(
        &mut self,
        cx: &mut Context<'_>,
        result: Poll<io::Result<TOutput>>,
    ) -> Poll<io::Result<TOutput>> {
        if result.is_ready() {
            self.stalled = None;
            return result;
        }
        let deadline = self
            .stalled
            .get_or_insert_with(|| Box::pin(sleep(WRITE_PROGRESS_TIMEOUT)));
        if deadline.as_mut().poll(cx).is_ready() {
            return Poll::Ready(Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "HTTP response write stalled",
            )));
        }
        Poll::Pending
    }
}

impl<T: AsyncRead + Unpin> AsyncRead for WriteDeadline<T> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_read(cx, buf)
    }
}

impl<T: AsyncWrite + Unpin> AsyncWrite for WriteDeadline<T> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let result = Pin::new(&mut self.io).poll_write(cx, buf);
        self.check(cx, result)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let result = Pin::new(&mut self.io).poll_write_vectored(cx, bufs);
        self.check(cx, result)
    }

    fn is_write_vectored(&self) -> bool {
        self.io.is_write_vectored()
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let result = Pin::new(&mut self.io).poll_flush(cx);
        self.check(cx, result)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let result = Pin::new(&mut self.io).poll_shutdown(cx);
        self.check(cx, result)
    }
}

#[cfg(test)]
mod tests;
