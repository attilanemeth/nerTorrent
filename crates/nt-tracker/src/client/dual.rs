use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4, SocketAddrV6};

use super::{TrackerClient, parse_url};
use crate::policy::is_public_ip;
use crate::{AnnounceRequest, AnnounceResponse, HttpTrackerSource, TrackerError};

#[cfg(test)]
mod tests;

/// Transport-specific options for [TrackerClient::announce_dual].
#[derive(Clone, Copy, Debug, Default)]
pub struct DualAnnounceOptions {
    /// Public IPv4 address to advertise explicitly via the legacy BEP 7 `ipv4` parameter.
    pub http_ipv4: Option<Ipv4Addr>,
    /// Public IPv6 address to advertise explicitly via the legacy BEP 7 `ipv6` parameter.
    pub http_ipv6: Option<Ipv6Addr>,
    /// UDP destinations to use in place of resolving the URL. `None` resolves both families.
    pub udp_endpoints: Option<UdpAnnounceEndpoints>,
}

/// Resolved tracker destinations. An omitted family is skipped.
#[derive(Clone, Copy, Debug, Default)]
pub struct UdpAnnounceEndpoints {
    /// IPv4 tracker destination.
    pub ipv4: Option<SocketAddrV4>,
    /// IPv6 tracker destination.
    pub ipv6: Option<SocketAddrV6>,
}

/// Result of a dual-stack announce. Use [Self::interval] and the family peer iterators
/// to consume the combined result, or match the transport for the original responses.
#[derive(Debug)]
pub enum DualAnnounce {
    /// A single HTTP(S) response can contain peers of both families.
    Http {
        /// Parsed response including tracker metadata.
        response: AnnounceResponse,
        /// Final responder's address classification, for applying peer address policy.
        source: HttpTrackerSource,
    },
    /// Independent UDP exchanges. `Ok(None)` means the family had no destination.
    Udp {
        /// IPv4 outcome.
        ipv4: Result<Option<AnnounceResponse>, TrackerError>,
        /// IPv6 outcome.
        ipv6: Result<Option<AnnounceResponse>, TrackerError>,
    },
}

impl DualAnnounce {
    /// The shortest interval in seconds among successful responses, or `None` if none succeeded.
    #[must_use]
    pub fn interval(&self) -> Option<u32> {
        match self {
            Self::Http { response, .. } => Some(response.interval),
            Self::Udp { ipv4, ipv6 } => [ipv4, ipv6]
                .into_iter()
                .filter_map(|result| result.as_ref().ok()?.as_ref())
                .map(|response| response.interval)
                .min(),
        }
    }

    /// Peers with IPv4 addresses from successful responses, in tracker order.
    pub fn peers_v4(&self) -> impl Iterator<Item = SocketAddr> + '_ {
        self.peers(false)
    }

    /// Peers with IPv6 addresses from successful responses, in tracker order.
    pub fn peers_v6(&self) -> impl Iterator<Item = SocketAddr> + '_ {
        self.peers(true)
    }

    fn peers(&self, ipv6: bool) -> impl Iterator<Item = SocketAddr> + '_ {
        let response = match self {
            Self::Http { response, .. } => Some(response),
            Self::Udp { ipv4, ipv6: v6 } => {
                let result = if ipv6 { v6 } else { ipv4 };
                result.as_ref().ok().and_then(Option::as_ref)
            }
        };
        response
            .into_iter()
            .flat_map(|response| response.peers.iter().copied())
            .filter(move |peer| peer.is_ipv6() == ipv6)
    }
}

impl TrackerClient {
    /// Announces once over HTTP(S), or concurrently to one UDP endpoint in each available family.
    ///
    /// HTTP(S) uses the opt-in `ipv4` and `ipv6` overrides. The caller supplies its own addresses.
    /// Apply the peer address policy using the returned source, as for
    /// [crate::HttpTracker::announce_with_source]. UDP uses the existing peer address policy for
    /// each responder and applies the reply limits per exchange.
    ///
    /// An invalid URL, failed DNS lookup or failed HTTP request returns an outer error. UDP
    /// destination and exchange errors are reported by family, including when both families fail.
    pub async fn announce_dual(
        &self,
        url: &str,
        req: &AnnounceRequest,
        options: DualAnnounceOptions,
    ) -> Result<DualAnnounce, TrackerError> {
        let parsed = parse_url(url)?;
        match parsed.scheme() {
            "http" | "https" => {
                let (response, source) = self
                    .http_tracker(url)
                    .announce_with_ips(req, options.http_ipv4, options.http_ipv6, None)
                    .await?;
                Ok(DualAnnounce::Http { response, source })
            }
            "udp" => {
                let tracker = self.udp_tracker(&parsed)?;
                if let Err(error) = &tracker.request_string {
                    return Err(error.clone());
                }
                let (v4, v6) = match options.udp_endpoints {
                    Some(endpoints) => (
                        endpoints.ipv4.map(SocketAddr::V4),
                        endpoints.ipv6.map(SocketAddr::V6),
                    ),
                    None => {
                        let addresses = tracker.resolve_addresses().await?;
                        let pick = |ipv6| select_endpoint(&addresses, ipv6, tracker.allow_local);
                        (pick(false), pick(true))
                    }
                };
                Ok(announce_udp_dual(v4, v6, async |addr| {
                    tracker.announce_to_checked(addr, &parsed, req).await
                })
                .await)
            }
            other => Err(TrackerError::UnsupportedScheme(other.to_owned())),
        }
    }
}

async fn announce_udp_dual(
    v4: Option<SocketAddr>,
    v6: Option<SocketAddr>,
    exchange: impl AsyncFn(SocketAddr) -> Result<AnnounceResponse, TrackerError>,
) -> DualAnnounce {
    let announce = async |endpoint: Option<SocketAddr>| {
        let Some(addr) = endpoint else {
            return Ok(None);
        };
        if addr.is_ipv6() && addr.ip().to_canonical().is_ipv4() {
            return Err(TrackerError::Network(
                "UDP IPv6 tracker address is IPv4-mapped".into(),
            ));
        }
        exchange(addr).await.map(Some)
    };
    let (ipv4, ipv6) = tokio::join!(announce(v4), announce(v6));
    DualAnnounce::Udp { ipv4, ipv6 }
}

fn select_endpoint(addresses: &[SocketAddr], ipv6: bool, allow_local: bool) -> Option<SocketAddr> {
    let mut family = addresses
        .iter()
        .copied()
        .filter(|addr| addr.is_ipv6() == ipv6);
    family
        .clone()
        .find(|addr| {
            (allow_local || is_public_ip(addr.ip())) && addr.ip().to_canonical().is_ipv6() == ipv6
        })
        // Keep the first rejected candidate so the checked exchange can report the error.
        .or_else(|| family.next())
}
