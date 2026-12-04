//! BEP 15 tracker client on a shared UDP mux.
//!
//! Spawn one client per running mux and clone its handle for all torrents that use that
//! socket. Pass resolved tracker addresses from the mux's address family. Connection IDs
//! are bound to the source socket, so IPv4 and IPv6 muxes have separate caches.
//!
//! The caller schedules announces. The handle divides scrapes into MTU-sized batches. Dropping a
//! request future cancels it. Dropping the last handle shuts down the actor and releases
//! outstanding mux registrations.
//!
//! ```no_run
//! # use std::net::SocketAddr;
//! use nt_net::udp::{Config, UdpMux};
//! use nt_tracker::AnnounceRequest;
//! use nt_tracker::udp_client::{UdpTrackerClient, UdpTrackerConfig};
//!
//! # async fn run(local: SocketAddr, endpoint: SocketAddr, request: AnnounceRequest)
//! #     -> Result<(), Box<dyn std::error::Error>> {
//! let (mux, receivers) = UdpMux::bind(local, Config::default())?;
//! let sender = mux.sender();
//! let mux_task = tokio::spawn(mux.run());
//! let client = UdpTrackerClient::spawn(sender, receivers.tracker, UdpTrackerConfig::default())?;
//! let url = url::Url::parse("udp://tracker.example:80/announce")?;
//! let result = client.announce_with_url(endpoint, &url, request).await;
//! mux_task.abort();
//! let response = result?;
//! # let _ = response;
//! # Ok(())
//! # }
//! ```

mod actor;
mod state;

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use nt_core::{Id20, InfoHash};
use nt_net::udp::{Receiver, UdpSender};
use rand::{Rng, SeedableRng, rngs::StdRng};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot};
use url::Url;

use crate::udp::{
    CONNECTION_ID_VALIDITY, MAX_RETRANSMIT_N, RetransmitSchedule, UdpResponse, announce_packet_len,
    announce_request_string, scrape_batch_size,
};
use crate::{AnnounceRequest, AnnounceResponse, ScrapeEntry, TrackerError};

/// Limits and timers for one mux-backed client.
#[derive(Clone, Debug)]
pub struct UdpTrackerConfig {
    /// Maximum accepted requests, including queued calls and calls waiting for a connect reply.
    /// Default 256: enough for every active torrent of a large session to announce to one UDP
    /// tracker in the same tick (the announce scheduler caps parallel UDP announces separately).
    /// Further calls wait for a free slot.
    pub max_in_flight: usize,
    /// Maximum number of endpoint connection IDs in the cache. Active endpoints
    /// also retain their current ID until their requests finish.
    pub max_cached_endpoints: usize,
    /// Wire retransmit schedule. Replacing an unusable connection ID also spends
    /// an attempt if no operation packet was sent with it. The attempt number cannot exceed 8.
    pub retransmit: RetransmitSchedule,
    /// Interval for retrying mux registrations and checking request deadlines.
    pub tick: Duration,
    /// Maximum time a send or registration can remain blocked by the local mux.
    pub backpressure_timeout: Duration,
    /// Connection ID lifetime, at most the BEP 15 limit of one minute.
    pub connection_id_ttl: Duration,
}

impl Default for UdpTrackerConfig {
    fn default() -> Self {
        Self {
            max_in_flight: 256,
            max_cached_endpoints: 256,
            retransmit: RetransmitSchedule::BEP15,
            tick: Duration::from_millis(50),
            backpressure_timeout: Duration::from_secs(15),
            connection_id_ttl: CONNECTION_ID_VALIDITY,
        }
    }
}

/// Failure of a mux-backed tracker operation.
#[derive(Clone, Eq, PartialEq, thiserror::Error)]
pub enum UdpTrackerError {
    /// The supplied limits or timers are invalid.
    #[error("invalid UDP tracker client configuration")]
    InvalidConfig,
    /// The client already has its configured maximum number of requests.
    #[error("too many pending UDP tracker requests")]
    Busy,
    /// The actor or its UDP mux stopped.
    #[error("UDP tracker client or mux closed")]
    Closed,
    /// The endpoint does not match the mux's address family.
    #[error("UDP tracker endpoint and mux have different address families")]
    WrongAddressFamily,
    /// The mux rejected a datagram for exceeding its size limit.
    #[error("UDP tracker datagram exceeds the mux size limit")]
    PacketTooLarge,
    /// The mux stayed saturated past the local backpressure deadline.
    #[error("UDP tracker mux backpressure timed out")]
    Backpressure,
    /// The request could not complete within its retransmit budget.
    #[error("UDP tracker did not respond")]
    Timeout,
    /// The tracker responded with BEP 15 action 3.
    /// The raw message is available by matching this variant. Formatting omits it.
    #[error("UDP tracker reported a failure")]
    TrackerFailure(String),
    /// The existing BEP 15 codec rejected a request or response.
    #[error(transparent)]
    Protocol(#[from] TrackerError),
}

impl std::fmt::Debug for UdpTrackerError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(self, f)
    }
}

/// Starts the task that owns the UDP tracker state for a mux.
#[derive(Debug)]
pub struct UdpTrackerClient;

impl UdpTrackerClient {
    /// Starts the client on the current Tokio runtime. The mux must be running and
    /// the receiver must be its tracker receiver.
    pub fn spawn(
        sender: UdpSender,
        receiver: Receiver,
        config: UdpTrackerConfig,
    ) -> Result<UdpTrackerHandle, UdpTrackerError> {
        Self::spawn_with_rng(sender, receiver, config, StdRng::from_rng(&mut rand::rng()))
    }

    /// Like [Self::spawn], with a caller-supplied transaction ID generator.
    /// Use an unpredictable generator outside deterministic tests.
    pub fn spawn_with_rng(
        sender: UdpSender,
        receiver: Receiver,
        config: UdpTrackerConfig,
        rng: impl Rng + Send + 'static,
    ) -> Result<UdpTrackerHandle, UdpTrackerError> {
        Self::spawn_with_limits(
            sender,
            receiver,
            config,
            crate::ResponseLimits::default(),
            rng,
        )
    }

    /// Starts a client with explicit reply limits and a caller-supplied transaction ID generator.
    pub fn spawn_with_limits(
        sender: UdpSender,
        receiver: Receiver,
        config: UdpTrackerConfig,
        limits: crate::ResponseLimits,
        rng: impl Rng + Send + 'static,
    ) -> Result<UdpTrackerHandle, UdpTrackerError> {
        if config.max_in_flight == 0
            || config.max_in_flight > Semaphore::MAX_PERMITS
            || config.max_cached_endpoints == 0
            || config.tick.is_zero()
            || tokio::time::Instant::now()
                .checked_add(config.tick)
                .is_none()
            || config.backpressure_timeout < config.tick
            || config.retransmit.base.is_zero()
            || config.retransmit.max_n > MAX_RETRANSMIT_N
            || config.connection_id_ttl.is_zero()
            || config.connection_id_ttl > CONNECTION_ID_VALIDITY
        {
            return Err(UdpTrackerError::InvalidConfig);
        }
        let runtime = tokio::runtime::Handle::try_current().map_err(|_| UdpTrackerError::Closed)?;
        let slots = Arc::new(Semaphore::new(config.max_in_flight));
        let (commands, queue) = mpsc::channel(config.max_in_flight);
        runtime.spawn(actor::run(sender, receiver, queue, config, limits, rng));
        Ok(UdpTrackerHandle { commands, slots })
    }
}

/// Clonable handle to one mux-backed UDP tracker client.
#[derive(Clone, Debug)]
pub struct UdpTrackerHandle {
    commands: mpsc::Sender<Command>,
    slots: Arc<Semaphore>,
}

impl UdpTrackerHandle {
    /// Announces to an endpoint without URLData, connecting first if needed.
    /// If the tracker URL is available, use [`Self::announce_with_url`].
    pub async fn announce(
        &self,
        endpoint: SocketAddr,
        request: AnnounceRequest,
    ) -> Result<AnnounceResponse, UdpTrackerError> {
        self.announce_with_request_string(endpoint, "", request, None)
            .await
    }

    /// Like [Self::announce], with a receipt for the admitted command's lifetime.
    ///
    /// Pass an empty slot. Once the command is admitted, the slot contains a receiver
    /// that closes after the actor releases the command, its permit and its pending send.
    /// To cancel and wait for that boundary, first drop the announce future, then await
    /// the receipt if present. Datagrams already admitted to the mux can still be sent.
    pub async fn announce_with_receipt(
        &self,
        endpoint: SocketAddr,
        request: AnnounceRequest,
        receipt: &mut Option<oneshot::Receiver<()>>,
    ) -> Result<AnnounceResponse, UdpTrackerError> {
        self.announce_with_request_string(endpoint, "", request, Some(receipt))
            .await
    }

    /// Announces to a resolved endpoint using the UDP URL's path and query as BEP 41 URLData.
    /// As in libtorrent, a missing path is treated as `/`. Fragments are excluded.
    /// Returns [`TrackerError::RequestTooLarge`] as a protocol error if the URLData would
    /// exceed the destination's datagram budget.
    pub async fn announce_with_url(
        &self,
        endpoint: SocketAddr,
        url: &Url,
        request: AnnounceRequest,
    ) -> Result<AnnounceResponse, UdpTrackerError> {
        self.announce_url(endpoint, url, request, None).await
    }

    /// Announces with BEP 41 URLData as in [Self::announce_with_url] and reports command
    /// admission and release through a receipt as in [Self::announce_with_receipt].
    pub async fn announce_with_url_and_receipt(
        &self,
        endpoint: SocketAddr,
        url: &Url,
        request: AnnounceRequest,
        receipt: &mut Option<oneshot::Receiver<()>>,
    ) -> Result<AnnounceResponse, UdpTrackerError> {
        self.announce_url(endpoint, url, request, Some(receipt))
            .await
    }

    async fn announce_url(
        &self,
        endpoint: SocketAddr,
        url: &Url,
        request: AnnounceRequest,
        receipt: Option<&mut Option<oneshot::Receiver<()>>>,
    ) -> Result<AnnounceResponse, UdpTrackerError> {
        if url.scheme() != "udp" {
            return Err(TrackerError::UnsupportedScheme(url.scheme().to_owned()).into());
        }
        let request_string = announce_request_string(url)?;
        self.announce_with_request_string(endpoint, &request_string, request, receipt)
            .await
    }

    async fn announce_with_request_string(
        &self,
        endpoint: SocketAddr,
        request_string: &str,
        mut request: AnnounceRequest,
        receipt: Option<&mut Option<oneshot::Receiver<()>>>,
    ) -> Result<AnnounceResponse, UdpTrackerError> {
        announce_packet_len(request_string.len(), endpoint.is_ipv6())?;
        // HTTP-only and unbounded. Never retain it in the command queue.
        request.tracker_id = None;
        match self
            .exchange(
                endpoint,
                Operation::Announce {
                    request,
                    request_string: request_string.into(),
                },
                receipt,
            )
            .await?
        {
            UdpResponse::Announce { response, .. } => Ok(response),
            _ => Err(TrackerError::InvalidResponse("expected UDP announce response").into()),
        }
    }

    /// Scrapes in MTU-sized batches, returning entries with their original hashes in request
    /// order. Uses the 20-byte wire representation for v2 and hybrid torrents. A count
    /// mismatch in any batch fails the operation. An empty slice returns immediately.
    pub async fn scrape(
        &self,
        endpoint: SocketAddr,
        hashes: &[InfoHash],
    ) -> Result<Vec<(InfoHash, ScrapeEntry)>, UdpTrackerError> {
        let mut result = Vec::with_capacity(hashes.len());
        for batch in hashes.chunks(scrape_batch_size(endpoint.is_ipv6())) {
            let wire_hashes = batch.iter().map(InfoHash::wire_id).collect();
            let entries = self
                .exchange(endpoint, Operation::Scrape(wire_hashes), None)
                .await?
                .into_scrape_entries(batch.len())?;
            result.extend(batch.iter().copied().zip(entries));
        }
        Ok(result)
    }

    async fn exchange(
        &self,
        endpoint: SocketAddr,
        operation: Operation,
        receipt: Option<&mut Option<oneshot::Receiver<()>>>,
    ) -> Result<UdpResponse, UdpTrackerError> {
        if self.commands.is_closed() {
            return Err(UdpTrackerError::Closed);
        }
        // Each command owns a slot through completion and carries at most one datagram's
        // worth of variable-length data. This bounds queued and active request bytes.
        let slot = self
            .slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| UdpTrackerError::Busy)?;
        let (reply, result) = oneshot::channel();
        let (lifetime, receipt) = if let Some(receipt) = receipt {
            let (sender, receiver) = oneshot::channel();
            (Some(sender), Some((receipt, receiver)))
        } else {
            (None, None)
        };
        self.commands
            .try_send(Command {
                endpoint,
                operation,
                reply,
                _slot: slot,
                _lifetime: lifetime,
            })
            .map_err(|err| match err {
                mpsc::error::TrySendError::Full(_) => UdpTrackerError::Busy,
                mpsc::error::TrySendError::Closed(_) => UdpTrackerError::Closed,
            })?;
        if let Some((receipt, receiver)) = receipt {
            *receipt = Some(receiver);
        }
        result.await.map_err(|_| UdpTrackerError::Closed)?
    }
}

struct Command {
    endpoint: SocketAddr,
    operation: Operation,
    reply: oneshot::Sender<Result<UdpResponse, UdpTrackerError>>,
    _slot: OwnedSemaphorePermit,
    // Drop last, after releasing the command's slot.
    _lifetime: Option<oneshot::Sender<()>>,
}

impl Command {
    fn finish(self, result: Result<UdpResponse, UdpTrackerError>) {
        // The caller may immediately submit another request after waking.
        drop(self._slot);
        drop(self._lifetime);
        let _ = self.reply.send(result);
    }
}

enum Operation {
    Announce {
        request: AnnounceRequest,
        request_string: Box<str>,
    },
    Scrape(Vec<Id20>),
}
