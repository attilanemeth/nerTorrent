//! Shared HTTP/1 transport for the standalone web service and the daemon.

use std::collections::HashMap;
use std::convert::Infallible;
use std::future::Future;
use std::io::{self, IoSlice};
use std::net::{IpAddr, Ipv6Addr};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Request, StatusCode};
use hyper_util::rt::{TokioIo, TokioTimer};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpListener;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, watch};
use tokio::task::JoinSet;
use tokio::time::{Sleep, sleep};

use crate::{Reply, Web, error};

/// Simultaneous connections; the accept loop waits while all slots are taken.
pub const MAX_CONNECTIONS: usize = 64;
// Leave room for other hosts while permitting parallel clients. A browser opens up to
// ~6 connections per host plus the SSE stream, Sonarr/Radarr in Docker share one bridge
// IP, and a reverse proxy on another host funnels every client through its single IP, so
// the cap must stay well above one browser's usage. Loopback clients (including a
// same-host reverse proxy) share only the global limit. IPv6 peers are grouped by /64,
// like the engine's per-IP admission rules, because a subscriber controls the whole prefix.
const MAX_CONNECTIONS_PER_IP: usize = 16;
/// Bounds incomplete headers and idle HTTP keep-alive connections.
pub const HEADER_READ_TIMEOUT: Duration = Duration::from_secs(10);
// Reclaim slots from non-reading clients without timing out quiet SSE streams.
const WRITE_PROGRESS_TIMEOUT: Duration = Duration::from_secs(15);
/// In-flight requests get this long to finish at shutdown.
pub const SHUTDOWN_GRACE: Duration = Duration::from_secs(2);

/// Serves the web UI and API until shutdown, returning 404 for unowned paths.
/// Closes any remaining connections after the grace period, including event streams.
///
/// # Errors
/// The connection semaphore is unusable. Accept errors are logged and retried.
pub async fn serve(
    listener: TcpListener,
    web: Arc<Web>,
    shutdown: impl Future<Output = ()>,
) -> io::Result<()> {
    listen(
        listener,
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
/// After the grace period the caller retains control of the runtime and remaining tasks.
///
/// # Errors
/// The connection semaphore is unusable. Accept errors are logged and retried.
pub async fn serve_http<F>(
    listener: TcpListener,
    shutdown: impl Future<Output = ()>,
    dispatch: impl Fn(IpAddr, Request<Incoming>) -> F + Clone + Send + 'static,
) -> io::Result<()>
where
    F: Future<Output = Reply> + Send + 'static,
{
    listen(listener, shutdown, dispatch, false).await
}

async fn listen<F>(
    listener: TcpListener,
    shutdown: impl Future<Output = ()>,
    dispatch: impl Fn(IpAddr, Request<Incoming>) -> F + Clone + Send + 'static,
    abort_after_grace: bool,
) -> io::Result<()>
where
    F: Future<Output = Reply> + Send + 'static,
{
    let mut connections = JoinSet::new();
    let slots = Arc::new(Semaphore::new(MAX_CONNECTIONS));
    let mut peers = HashMap::new();
    let (stop_tx, stop_rx) = watch::channel(false);
    tokio::pin!(shutdown);
    loop {
        let permit = tokio::select! {
            biased;
            () = &mut shutdown => break,
            permit = Arc::clone(&slots).acquire_owned() => {
                permit.map_err(io::Error::other)?
            }
        };
        let (stream, peer) = tokio::select! {
            biased;
            () = &mut shutdown => break,
            accepted = listener.accept() => match accepted {
                Ok(accepted) => accepted,
                Err(e) => {
                    tracing::warn!("accept failed: {e}");
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    continue;
                }
            },
        };
        let peer_ip = peer.ip();
        let Ok(peer_slot) = peer_slot(&mut peers, peer_ip.to_canonical()) else {
            continue;
        };
        let dispatch = dispatch.clone();
        let mut stop = stop_rx.clone();
        let connection = async move {
            let _slots = (permit, peer_slot);
            let service = service_fn(move |request: Request<Incoming>| {
                let response = dispatch(peer_ip, request);
                async move { Ok::<_, Infallible>(response.await) }
            });
            let connection = http1::Builder::new()
                .timer(TokioTimer::new())
                .header_read_timeout(HEADER_READ_TIMEOUT)
                .serve_connection(TokioIo::new(WriteDeadline::new(stream)), service);
            tokio::pin!(connection);
            let result = tokio::select! {
                result = connection.as_mut() => result,
                () = async { let _ = stop.wait_for(|stopping| *stopping).await; } => {
                    connection.as_mut().graceful_shutdown();
                    connection.await
                }
            };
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
    if tokio::time::timeout(SHUTDOWN_GRACE, slots.acquire_many(all))
        .await
        .is_err()
    {
        tracing::warn!("some connections were still busy after {SHUTDOWN_GRACE:?}");
    }
    connections.shutdown().await;
    Ok(())
}

fn peer_slot(
    peers: &mut HashMap<IpAddr, Arc<Semaphore>>,
    ip: IpAddr,
) -> Result<Option<OwnedSemaphorePermit>, tokio::sync::TryAcquireError> {
    // The accept loop owns the map. Forget hosts with no active connections.
    peers.retain(|_, slots| slots.available_permits() < MAX_CONNECTIONS_PER_IP);
    if ip.is_loopback() {
        return Ok(None);
    }
    let key = match ip {
        IpAddr::V6(v6) => {
            let [a, b, c, d, ..] = v6.segments();
            IpAddr::V6(Ipv6Addr::new(a, b, c, d, 0, 0, 0, 0))
        }
        v4 => v4,
    };
    let slots = peers
        .entry(key)
        .or_insert_with(|| Arc::new(Semaphore::new(MAX_CONNECTIONS_PER_IP)));
    Arc::clone(slots).try_acquire_owned().map(Some)
}

struct WriteDeadline<T> {
    io: T,
    stalled: Option<Pin<Box<Sleep>>>,
}

impl<T> WriteDeadline<T> {
    fn new(io: T) -> Self {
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
mod tests {
    use super::*;
    use std::net::Ipv4Addr;
    use tokio::io::{AsyncReadExt, AsyncWriteExt, duplex};
    use tokio::time::{Instant, advance, timeout};

    #[test]
    fn a_remote_ip_cannot_use_other_hosts_slots() {
        let mut peers = HashMap::new();
        let ip = IpAddr::V4(Ipv4Addr::new(192, 0, 2, 1));
        let other = IpAddr::V4(Ipv4Addr::new(192, 0, 2, 2));
        let localhost = IpAddr::V4(Ipv4Addr::LOCALHOST);
        let mut held: Vec<_> = (0..MAX_CONNECTIONS_PER_IP)
            .map(|_| {
                peer_slot(&mut peers, ip)
                    .expect("available slot")
                    .expect("remote permit")
            })
            .collect();
        assert!(peer_slot(&mut peers, ip).is_err());
        assert!(
            peer_slot(&mut peers, other)
                .expect("separate slots")
                .is_some()
        );
        assert!(peer_slot(&mut peers, localhost).expect("exempt").is_none());
        assert_eq!(peers.len(), 1, "disconnect prunes the other host");
        drop(held.pop());
        assert!(peer_slot(&mut peers, ip).expect("released slot").is_some());
    }

    #[test]
    fn ipv6_peers_share_slots_per_64_prefix() {
        let mut peers = HashMap::new();
        let a: IpAddr = "2001:db8:1:2::1".parse().expect("addr");
        let same_prefix: IpAddr = "2001:db8:1:2:ffff::9".parse().expect("addr");
        let other_prefix: IpAddr = "2001:db8:1:3::1".parse().expect("addr");
        let _held: Vec<_> = (0..MAX_CONNECTIONS_PER_IP)
            .map(|_| peer_slot(&mut peers, a).expect("slot"))
            .collect();
        assert!(peer_slot(&mut peers, same_prefix).is_err());
        assert!(peer_slot(&mut peers, other_prefix).is_ok());
    }

    #[tokio::test(start_paused = true)]
    async fn stalled_response_write_times_out_after_last_progress() {
        let (server, mut client) = duplex(1);
        let mut server = WriteDeadline::new(server);
        // No response data is pending. Quiet connections can stay open indefinitely.
        advance(WRITE_PROGRESS_TIMEOUT * 2).await;
        server.write_all(b"a").await.expect("first write");
        let start = Instant::now();
        let send = tokio::spawn(async move { server.write_all(b"bc").await });

        let almost = WRITE_PROGRESS_TIMEOUT - Duration::from_secs(1);
        tokio::task::yield_now().await;
        advance(almost).await;
        assert!(!send.is_finished());
        assert_eq!(client.read_u8().await.expect("first byte"), b'a');
        tokio::task::yield_now().await;

        let error = timeout(WRITE_PROGRESS_TIMEOUT + Duration::from_secs(1), send)
            .await
            .expect("stalled write deadline")
            .expect("writer task")
            .expect_err("client stopped reading");
        assert_eq!(error.kind(), io::ErrorKind::TimedOut);
        assert_eq!(start.elapsed(), almost + WRITE_PROGRESS_TIMEOUT);
        assert_eq!(client.read_u8().await.expect("progress byte"), b'b');
    }
}
