use nt_net::binding::Binding;

use std::io;
use std::net::{IpAddr, Ipv4Addr, SocketAddr, ToSocketAddrs};
use std::sync::Arc;

use reqwest::dns::{Addrs, Name, Resolve, Resolving};
use tokio::sync::Semaphore;
use url::{Host, Url};

use super::FetchError;

const MAX_DNS_LOOKUPS: usize = 32;
const MAX_RESOLVED_ADDRESSES: usize = 32;

/// Destination policy for a web seed fetcher.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum AddressFilter {
    /// Accept public IP addresses only. This uses the tracker crate's public-IP
    /// semantics, including checks on IPv4-mapped IPv6 and the well-known NAT64 prefix.
    #[default]
    PublicOnly,
    /// Also allow one explicitly trusted IP address. IPv4-mapped IPv6 addresses
    /// compare as IPv4. The exception is dropped after any redirect from a public
    /// address or a connection with unknown peer address.
    AllowIp(IpAddr),
    /// Also allow loopback, private and link-local destinations, including for the
    /// initial request. Redirects keep this permission only while every response
    /// came from a local peer. A public or unknown peer restricts the remainder
    /// of the chain to public addresses, including addresses returned by DNS.
    AllowLocal,
}

impl AddressFilter {
    fn allows(self, ip: IpAddr) -> bool {
        is_public_ip(ip)
            || match self {
                Self::PublicOnly => false,
                Self::AllowIp(trusted) => trusted.to_canonical() == ip.to_canonical(),
                Self::AllowLocal => is_local_ip(ip),
            }
    }

    pub(super) fn check_literal(self, url: &Url) -> Result<(), FetchError> {
        let ip = match url.host() {
            Some(Host::Ipv4(ip)) => IpAddr::V4(ip),
            Some(Host::Ipv6(ip)) => IpAddr::V6(ip),
            // The connector's resolver checks domain names when opening a socket.
            Some(Host::Domain(_)) => return Ok(()),
            None => return Err(FetchError::AddressBlocked),
        };
        if self.allows(ip) {
            Ok(())
        } else {
            Err(FetchError::AddressBlocked)
        }
    }

    pub(super) fn after_redirect(self, peer: Option<SocketAddr>) -> Self {
        match (self, peer) {
            (Self::AllowIp(_), Some(addr)) if !is_public_ip(addr.ip()) => self,
            (Self::AllowLocal, Some(addr)) if is_local_ip(addr.ip()) => self,
            _ => Self::PublicOnly,
        }
    }
}

fn is_local_ip(ip: IpAddr) -> bool {
    match normalize_ip(ip) {
        IpAddr::V4(ip) => ip.is_loopback() || ip.is_private() || ip.is_link_local(),
        IpAddr::V6(ip) => ip.is_loopback() || ip.is_unique_local() || ip.is_unicast_link_local(),
    }
}

// Keep this in sync with nt-tracker::policy::is_public_ip. It is crate-private
// there, and the web seed driver does not depend on the tracker stack.
fn is_public_ip(ip: IpAddr) -> bool {
    match normalize_ip(ip) {
        IpAddr::V4(ip) => is_public_ipv4(ip),
        IpAddr::V6(ip) => match ip.segments() {
            [0x2001, 0..=0x01ff | 0x0db8, ..] | [0x2002, ..] | [0x3fff, 0..=0x0fff, ..] => false,
            [0x2000..=0x3fff, ..] => true,
            _ => false,
        },
    }
}

fn normalize_ip(ip: IpAddr) -> IpAddr {
    let ip = ip.to_canonical();
    // RFC 6052 embeds IPv4 in the low 32 bits of 64:ff9b::/96.
    if let IpAddr::V6(ipv6) = ip
        && let [0x0064, 0xff9b, 0, 0, 0, 0, high, low] = ipv6.segments()
    {
        return Ipv4Addr::from((u32::from(high) << 16) | u32::from(low)).into();
    }
    ip
}

fn is_public_ipv4(ip: Ipv4Addr) -> bool {
    !matches!(
        ip.octets(),
        [0 | 10 | 127 | 224..=255, ..]
            | [100, 64..=127, ..]
            | [169, 254, ..]
            | [172, 16..=31, ..]
            | [192, 0, 0 | 2, _]
            | [192, 88, 99, _]
            | [192, 168, ..]
            | [198, 18 | 19, ..]
            | [198, 51, 100, _]
            | [203, 0, 113, _]
    )
}

#[derive(Debug, thiserror::Error)]
#[error("web seed DNS returned no permitted address")]
pub(super) struct NoPermittedAddress;

pub(super) struct FilteredResolver {
    binding: Option<Binding>,
    filter: AddressFilter,
    slots: Arc<Semaphore>,
}

impl FilteredResolver {
    pub(super) fn public() -> Self {
        Self {
            binding: None,
            filter: AddressFilter::PublicOnly,
            slots: Arc::new(Semaphore::new(MAX_DNS_LOOKUPS)),
        }
    }

    pub(super) fn with_binding(mut self, binding: Binding) -> Self {
        self.binding = Some(binding);
        self
    }

    pub(super) fn with_filter(&self, filter: AddressFilter) -> Self {
        Self {
            binding: self.binding.clone(),
            filter,
            slots: Arc::clone(&self.slots),
        }
    }

    pub(super) fn resolve_with<I: Iterator<Item = SocketAddr>>(
        &self,
        name: Name,
        lookup: impl FnOnce(&str) -> io::Result<I> + Send + 'static,
    ) -> Resolving {
        let slots = Arc::clone(&self.slots);
        let filter = self.filter;
        Box::pin(async move {
            let slot = slots.acquire_owned().await?;
            let addresses = tokio::task::spawn_blocking(move || {
                // Dropping the HTTP request cannot cancel getaddrinfo.
                let _slot = slot;
                let resolved = lookup(name.as_str())?;
                Ok::<_, io::Error>(permitted_addresses(filter, resolved))
            })
            .await??;
            if addresses.is_empty() {
                return Err(NoPermittedAddress.into());
            }
            // Reqwest connects to these addresses directly, keeping the URL hostname for TLS.
            Ok(Box::new(addresses.into_iter()) as Addrs)
        })
    }
}

impl Resolve for FilteredResolver {
    fn resolve(&self, name: Name) -> Resolving {
        let Some(binding) = self.binding.clone() else {
            return self.resolve_with(name, |host| (host, 0).to_socket_addrs());
        };
        let slots = Arc::clone(&self.slots);
        let filter = self.filter;
        Box::pin(async move {
            let _slot = slots.acquire_owned().await?;
            let ips = binding.lookup(name.as_str()).await?;
            let addresses =
                permitted_addresses(filter, ips.into_iter().map(|ip| SocketAddr::new(ip, 0)));
            if addresses.is_empty() {
                return Err(NoPermittedAddress.into());
            }
            Ok(Box::new(addresses.into_iter()) as Addrs)
        })
    }
}

fn permitted_addresses(
    filter: AddressFilter,
    addresses: impl Iterator<Item = SocketAddr>,
) -> Vec<SocketAddr> {
    addresses
        .filter(|addr| filter.allows(addr.ip()))
        .take(MAX_RESOLVED_ADDRESSES)
        .collect()
}

#[cfg(test)]
mod tests;
