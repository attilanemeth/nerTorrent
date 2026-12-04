//! An HTTP/1 exchange owns the connection driver from TCP dial through body consumption.

use std::{
    future::poll_fn,
    io,
    net::{IpAddr, SocketAddr},
    pin::{Pin, pin},
    sync::Arc,
    task::Poll,
    time::Duration,
};

use base64::{Engine as _, engine::general_purpose::STANDARD};
use bytes::Bytes;
use http_body_util::{BodyExt as _, Empty};
use hyper::{
    Request, Response,
    body::Incoming,
    client::conn::http1,
    header::{self, HeaderMap, HeaderValue},
};
use hyper_util::rt::TokioIo;
use percent_encoding::percent_decode_str;
use reqwest::dns::{Addrs, Resolve};
use rustls::{ClientConfig, pki_types::ServerName};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    net::TcpStream,
};
use tokio_rustls::{TlsConnector, client::TlsStream};
use tokio_util::{either::Either, sync::CancellationToken};
use url::{Host, Position, Url};

use crate::binding::Binding;

type SocketIo = Either<TcpStream, Box<TlsStream<TcpStream>>>;
#[cfg(not(test))]
type Io = SocketIo;
#[cfg(test)]
type Io = Either<SocketIo, tokio::io::DuplexStream>;
type Connection = http1::Connection<TokioIo<Io>, Empty<Bytes>>;
const FAMILY_FALLBACK: Duration = Duration::from_millis(300);

/// A restricted HTTP exchange could not be completed.
#[derive(Debug, thiserror::Error)]
pub enum BoundError {
    /// The network generation has retired.
    #[error("bound HTTP network closed")]
    Closed,
    /// Neither the literal nor any resolved address matched the binding and family.
    #[error("no address for the bound HTTP address family")]
    NoAddressForFamily,
    /// Request construction failed.
    #[error("invalid bound HTTP request")]
    Request,
    /// The filtered resolver failed.
    #[error("bound HTTP DNS lookup failed")]
    Dns(#[source] Box<dyn std::error::Error + Send + Sync>),
    /// Socket setup or the connection attempt failed.
    #[error("bound HTTP connection failed")]
    Connect(#[source] io::Error),
    /// The TLS handshake failed.
    #[error("bound HTTPS handshake failed")]
    Tls(#[source] io::Error),
    /// The HTTP/1 handshake or exchange failed.
    #[error("bound HTTP exchange failed")]
    Http(#[from] hyper::Error),
}

/// An unpooled HTTP/1 client for one resolved device and cancellation lifetime.
#[derive(Clone, Debug)]
pub struct BoundClient {
    binding: Binding,
    cancel: CancellationToken,
    tls: Arc<ClientConfig>,
}

impl BoundClient {
    /// Creates a client using offline platform certificate verification, with bundled
    /// Mozilla roots as a fallback if the platform verifier cannot initialize.
    pub fn new(binding: Binding, cancel: CancellationToken) -> Self {
        Self {
            binding,
            cancel,
            tls: Arc::new(super::bound_tls()),
        }
    }

    /// The immutable source binding.
    pub fn binding(&self) -> &Binding {
        &self.binding
    }

    /// The cancellation signal that closes exchanges on this binding.
    pub fn cancellation(&self) -> &CancellationToken {
        &self.cancel
    }

    /// Opens a single connection for a GET. The caller checks literal destination policy,
    /// provides a filtered resolver and handles redirects as separate GETs.
    pub async fn get(
        &self,
        url: &Url,
        headers: HeaderMap,
        resolver: &dyn Resolve,
        family: Option<bool>,
    ) -> Result<BoundResponse, BoundError> {
        self.get_with_dial(url, headers, resolver, family, |address| {
            self.binding.connect_by_index(address)
        })
        .await
    }

    async fn get_with_dial<F: Future<Output = io::Result<TcpStream>> + Send>(
        &self,
        url: &Url,
        headers: HeaderMap,
        resolver: &dyn Resolve,
        family: Option<bool>,
        dial: impl Fn(SocketAddr) -> F + Copy + Send,
    ) -> Result<BoundResponse, BoundError> {
        self.while_open(self.exchange(url, headers, resolver, family, dial))
            .await
    }

    async fn while_open<T>(
        &self,
        work: impl Future<Output = Result<T, BoundError>>,
    ) -> Result<T, BoundError> {
        tokio::select! {
            biased;
            () = self.cancel.cancelled() => Err(BoundError::Closed),
            result = work => result,
        }
    }

    async fn exchange<F: Future<Output = io::Result<TcpStream>> + Send>(
        &self,
        url: &Url,
        headers: HeaderMap,
        resolver: &dyn Resolve,
        family: Option<bool>,
        dial: impl Fn(SocketAddr) -> F + Copy + Send,
    ) -> Result<BoundResponse, BoundError> {
        let https = match url.scheme() {
            "http" => false,
            "https" => true,
            _ => return Err(BoundError::Request),
        };
        let port = url
            .port_or_known_default()
            .filter(|port| *port != 0)
            .ok_or(BoundError::Request)?;
        let host = url.host().ok_or(BoundError::Request)?;
        let request = request(url, headers)?;
        let (addresses, server_name): (Addrs, _) = match host {
            Host::Domain(host) => {
                let name = host.parse().map_err(|_| BoundError::Request)?;
                let server_name = ServerName::try_from(host.to_owned());
                (
                    resolver.resolve(name).await.map_err(BoundError::Dns)?,
                    server_name,
                )
            }
            Host::Ipv4(ip) => literal(ip.into()),
            Host::Ipv6(ip) => literal(ip.into()),
        };
        let tls = https
            .then(|| server_name.map_err(|_| BoundError::Request))
            .transpose()?;

        let addresses = addresses
            .filter(|address| {
                family.is_none_or(|v6| v6 == address.is_ipv6())
                    && self.binding.supports(address.ip())
            })
            .map(|mut address| {
                if url.port().is_some() || address.port() == 0 {
                    address.set_port(port);
                }
                address
            });
        let stream = self.connect(addresses, dial).await?;
        self.send(stream, tls, request).await
    }

    async fn connect<F: Future<Output = io::Result<TcpStream>> + Send>(
        &self,
        mut addresses: impl Iterator<Item = SocketAddr>,
        dial: impl Fn(SocketAddr) -> F + Copy + Send,
    ) -> Result<TcpStream, BoundError> {
        let first = addresses.next().ok_or(BoundError::NoAddressForFamily)?;
        let (preferred, alternate): (Vec<_>, Vec<_>) =
            addresses.partition(|address| address.is_ipv6() == first.is_ipv6());
        let mut preferred =
            pin!(self.connect_family(std::iter::once(first).chain(preferred), dial));
        if alternate.is_empty() {
            return preferred.await;
        }

        // Keep the connector's staggered IPv4/IPv6 fallback. Both dials belong to this
        // exchange, so winning or cancelling drops the competing socket immediately.
        let alternate = self.connect_family(alternate, dial);
        match tokio::time::timeout(FAMILY_FALLBACK, &mut preferred).await {
            Ok(Ok(stream)) => return Ok(stream),
            Ok(Err(primary)) => return alternate.await.or(Err(primary)),
            Err(_) => {}
        }
        let mut alternate = pin!(alternate);
        tokio::select! {
            biased;
            result = &mut preferred => match result {
                Ok(stream) => Ok(stream),
                Err(primary) => alternate.await.or(Err(primary)),
            },
            result = &mut alternate => match result {
                Ok(stream) => Ok(stream),
                Err(_) => preferred.await,
            },
        }
    }

    async fn connect_family<F: Future<Output = io::Result<TcpStream>> + Send>(
        &self,
        addresses: impl IntoIterator<Item = SocketAddr>,
        dial: impl Fn(SocketAddr) -> F + Send,
    ) -> Result<TcpStream, BoundError> {
        let mut first_error = BoundError::NoAddressForFamily;
        for address in addresses {
            // Cancellation can arrive while a resolver returns ready in the same poll.
            if self.cancel.is_cancelled() {
                return Err(BoundError::Closed);
            }
            match dial(address).await {
                Ok(stream) => return Ok(stream),
                Err(error) if matches!(first_error, BoundError::NoAddressForFamily) => {
                    first_error = BoundError::Connect(error);
                }
                Err(_) => {}
            }
        }
        Err(first_error)
    }

    async fn send(
        &self,
        stream: TcpStream,
        tls: Option<ServerName<'static>>,
        request: Request<Empty<Bytes>>,
    ) -> Result<BoundResponse, BoundError> {
        stream.set_nodelay(true).map_err(BoundError::Connect)?;
        let peer = stream.peer_addr().map_err(BoundError::Connect)?;
        let io: SocketIo = match tls {
            Some(name) => Either::Right(Box::new(self.handshake_tls(name, stream).await?)),
            None => Either::Left(stream),
        };
        #[cfg(test)]
        let io = Either::Left(io);
        self.send_on(io, peer, request).await
    }

    async fn handshake_tls<I: AsyncRead + AsyncWrite + Unpin>(
        &self,
        name: ServerName<'static>,
        io: I,
    ) -> Result<TlsStream<I>, BoundError> {
        TlsConnector::from(Arc::clone(&self.tls))
            .connect(name, io)
            .await
            .map_err(BoundError::Tls)
    }

    async fn send_on(
        &self,
        io: Io,
        peer: SocketAddr,
        request: Request<Empty<Bytes>>,
    ) -> Result<BoundResponse, BoundError> {
        let (mut sender, connection) = http1::handshake(TokioIo::new(io)).await?;
        let mut connection = Some(Box::new(connection));
        let head = drive(&mut connection, sender.send_request(request)).await?;
        Ok(BoundResponse {
            head,
            connection,
            peer,
            cancel: self.cancel.clone(),
        })
    }
}

#[cfg(all(test, target_os = "macos"))]
mod tests;

fn literal(
    ip: IpAddr,
) -> (
    Addrs,
    Result<ServerName<'static>, rustls::pki_types::InvalidDnsNameError>,
) {
    (
        Box::new(std::iter::once(SocketAddr::new(ip, 0))),
        Ok(ServerName::IpAddress(ip.into())),
    )
}

fn request(url: &Url, mut headers: HeaderMap) -> Result<Request<Empty<Bytes>>, BoundError> {
    let mut request = Request::get(&url[Position::BeforePath..Position::AfterQuery])
        .body(Empty::new())
        .map_err(|_| BoundError::Request)?;
    headers.insert(
        header::HOST,
        HeaderValue::from_str(&url[Position::BeforeHost..Position::AfterPort])
            .map_err(|_| BoundError::Request)?,
    );
    headers.insert(header::CONNECTION, HeaderValue::from_static("close"));
    headers
        .entry(header::ACCEPT)
        .or_insert(HeaderValue::from_static("*/*"));
    if let Ok(user) = percent_decode_str(url.username()).decode_utf8() {
        let password = url
            .password()
            .and_then(|password| percent_decode_str(password).decode_utf8().ok());
        if !user.is_empty() || password.is_some() {
            let credentials =
                STANDARD.encode(format!("{user}:{}", password.as_deref().unwrap_or("")));
            let mut value = HeaderValue::from_str(&format!("Basic {credentials}"))
                .map_err(|_| BoundError::Request)?;
            value.set_sensitive(true);
            headers.insert(header::AUTHORIZATION, value);
        }
    }
    *request.headers_mut() = headers;
    Ok(request)
}

/// A restricted response and its connection. It reads the socket only while the
/// caller waits for headers or polls the body, so quota waits apply backpressure.
pub struct BoundResponse {
    pub(super) head: Response<Incoming>,
    pub(super) peer: SocketAddr,
    connection: Option<Box<Connection>>,
    cancel: CancellationToken,
}

impl std::fmt::Debug for BoundResponse {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BoundResponse")
            .field("status", &self.head.status())
            .field("peer", &self.peer)
            .finish_non_exhaustive()
    }
}

impl BoundResponse {
    pub(super) async fn chunk(&mut self) -> Result<Option<Bytes>, BoundError> {
        loop {
            let frame = tokio::select! {
                biased;
                () = self.cancel.cancelled() => {
                    self.connection = None;
                    return Err(BoundError::Closed);
                }
                result = drive(&mut self.connection, async {
                    self.head.body_mut().frame().await.transpose()
                }) => result?,
            };
            let Some(frame) = frame else {
                self.connection = None;
                return Ok(None);
            };
            if let Ok(data) = frame.into_data() {
                return Ok(Some(data));
            }
        }
    }
}

// Hyper's body channel and the connection wake each other. Poll the consumer first
// to drain a ready frame before reading more, and give it the final result if the
// driver finished during this poll.
async fn drive<T>(
    connection: &mut Option<Box<Connection>>,
    operation: impl Future<Output = Result<T, hyper::Error>>,
) -> Result<T, hyper::Error> {
    let mut operation = pin!(operation);
    poll_fn(|cx| {
        if let Poll::Ready(result) = operation.as_mut().poll(cx) {
            return Poll::Ready(result);
        }
        if let Some(driver) = connection {
            match Pin::new(driver.as_mut()).poll(cx) {
                Poll::Pending => {}
                Poll::Ready(result) => {
                    *connection = None;
                    let received = operation.as_mut().poll(cx);
                    if received.is_pending()
                        && let Err(error) = result
                    {
                        return Poll::Ready(Err(error));
                    }
                    return received;
                }
            }
        }
        Poll::Pending
    })
    .await
}
