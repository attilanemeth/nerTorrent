//! Direct HTTP transport with address validation before every connection.

use std::{error::Error as _, io, net::SocketAddr, sync::Arc};

use nt_net::http_client::{BodyError, BoundClient, BoundError, Response};
use reqwest::{
    Client, StatusCode,
    header::{HeaderMap, HeaderValue, LOCATION, USER_AGENT},
    redirect::Policy,
};
use tokio_util::sync::CancellationToken;
use url::{Host, Url};

use crate::dns::{HttpResolver, NoAddressForFamily, Resolver};
use crate::policy::{TrackerPolicy, is_public_ip};
use crate::types::{HttpTrackerSource, TrackerError};

use super::{ClientConfig, ClientLimits};

#[derive(Clone, Debug)]
pub(super) struct HttpTransport {
    clients: Clients,
    redirects: usize,
    /// Requests go through a proxy: the peer address of a response is the proxy's, not the
    /// tracker's, so it says nothing about where the tracker is.
    proxied: bool,
}

#[derive(Clone, Debug)]
enum Clients {
    /// Indexed by `[allow_local][family]`, family 0 = any, 1 = IPv4 only, 2 = IPv6 only.
    Reqwest([[Client; 3]; 2]),
    Bound {
        client: BoundClient,
        resolver: Resolver,
        user_agent: HeaderValue,
    },
}

impl HttpTransport {
    pub(super) fn new(
        cfg: &ClientConfig,
        limits: ClientLimits,
        resolver: &Resolver,
        proxy: Option<&reqwest::Proxy>,
        cancel: Option<CancellationToken>,
    ) -> Result<Self, TrackerError> {
        if cfg.system_proxy {
            return Err(TrackerError::Network(
                "system proxies are unsupported for tracker destination validation".into(),
            ));
        }
        let clients = if let Some(binding) = resolver.binding() {
            let user_agent = cfg.user_agent.parse().map_err(|_| {
                TrackerError::Network("HTTP client or request construction failed".into())
            })?;
            Clients::Bound {
                client: BoundClient::new(binding.clone(), cancel.unwrap_or_default()),
                resolver: resolver.clone(),
                user_agent,
            }
        } else {
            Clients::Reqwest(Self::reqwest_clients(cfg, resolver, proxy)?)
        };
        Ok(Self {
            clients,
            redirects: limits.http_redirects,
            proxied: proxy.is_some(),
        })
    }

    fn reqwest_clients(
        cfg: &ClientConfig,
        resolver: &Resolver,
        proxy: Option<&reqwest::Proxy>,
    ) -> Result<[[Client; 3]; 2], TrackerError> {
        let build = |public_only, ipv6: Option<bool>| {
            let builder = || {
                let builder = Client::builder()
                    .timeout(cfg.http_timeout)
                    .dns_resolver(Arc::new(HttpResolver {
                        resolver: resolver.clone(),
                        public_only,
                        ipv6,
                    }))
                    // System proxies could resolve the tracker hostname independently. An
                    // explicitly configured proxy is the caller's choice (see `proxy`).
                    .no_proxy()
                    .redirect(Policy::none())
                    .referer(false)
                    // Disable pooling so each hop runs through the connector's address checks.
                    .pool_max_idle_per_host(0)
                    .user_agent(cfg.user_agent.as_str());
                match proxy {
                    Some(proxy) => builder.proxy(proxy.clone()),
                    None => builder,
                }
            };
            nt_net::http_client::build(builder).map_err(http_err)
        };
        let family = |public_only| -> Result<[Client; 3], TrackerError> {
            Ok([
                build(public_only, None)?,
                build(public_only, Some(false))?,
                build(public_only, Some(true))?,
            ])
        };
        Ok([family(true)?, family(false)?])
    }

    pub(super) async fn get(
        &self,
        mut url: Url,
        mut allow_local: bool,
        policy: TrackerPolicy,
        ipv6: Option<bool>,
    ) -> Result<(Response, HttpTrackerSource), TrackerError> {
        let mut redirects = Redirects {
            remaining: self.redirects,
            previously_public: false,
        };
        loop {
            if let Clients::Bound { client, .. } = &self.clients
                && client.cancellation().is_cancelled()
            {
                return Err(TrackerError::NetworkClosed);
            }
            check_http_target(&url, allow_local)?;
            if !self.proxied {
                check_family(&url, ipv6)?;
            }
            let family = if self.proxied { None } else { ipv6 };
            let response = match &self.clients {
                Clients::Reqwest(clients) => {
                    let index = family.map_or(0, |v6| 1 + usize::from(v6));
                    clients[usize::from(allow_local)][index]
                        .get(url.clone())
                        .send()
                        .await
                        .map(Response::Reqwest)
                        .map_err(http_err)?
                }
                Clients::Bound {
                    client,
                    resolver,
                    user_agent,
                } => {
                    if family.is_some_and(|v6| client.binding().local_addr(v6, 0).is_none()) {
                        return Err(TrackerError::NoAddressForFamily);
                    }
                    let resolver = HttpResolver {
                        resolver: resolver.clone(),
                        public_only: !allow_local,
                        ipv6: family,
                    };
                    let mut headers = HeaderMap::new();
                    headers.insert(USER_AGENT, user_agent.clone());
                    client
                        .get(&url, headers, &resolver, family)
                        .await
                        .map(Response::Bound)
                        .map_err(bound_error)?
                }
            };
            match redirects.on_response(
                &url,
                redirect_location(&response)?,
                // Through a proxy the remote address is the proxy's: unknown, so a redirect
                // cannot inherit permissions from it (a localhost proxy is not a local tracker).
                if self.proxied {
                    None
                } else {
                    response.remote_addr()
                },
                policy,
            )? {
                NextHop::Follow {
                    url: target,
                    allow_local: allowed,
                } => (url, allow_local) = (target, allowed),
                NextHop::Complete(source) => return Ok((response, source)),
            }
        }
    }
}

/// A literal address skips the family-filtering resolver: refuse one of the other family.
fn check_family(url: &Url, ipv6: Option<bool>) -> Result<(), TrackerError> {
    let literal_v6 = match url.host() {
        Some(Host::Ipv4(_)) => false,
        Some(Host::Ipv6(_)) => true,
        _ => return Ok(()),
    };
    match ipv6 {
        Some(v6) if v6 != literal_v6 => Err(TrackerError::NoAddressForFamily),
        _ => Ok(()),
    }
}

struct Redirects {
    remaining: usize,
    previously_public: bool,
}

enum NextHop {
    Follow { url: Url, allow_local: bool },
    Complete(HttpTrackerSource),
}

impl Redirects {
    fn on_response(
        &mut self,
        previous: &Url,
        location: Option<&str>,
        remote: Option<SocketAddr>,
        policy: TrackerPolicy,
    ) -> Result<NextHop, TrackerError> {
        let source = HttpTrackerSource::from_remote_addr(remote);
        let Some(location) = location else {
            return Ok(NextHop::Complete(source));
        };
        self.remaining = self
            .remaining
            .checked_sub(1)
            .ok_or_else(|| TrackerError::Network("HTTP redirect limit reached".into()))?;
        // Missing address metadata cannot carry local permissions to another hop.
        self.previously_public |= source != HttpTrackerSource::NonPublic;
        let mut url = previous
            .join(location)
            .map_err(|_| TrackerError::BadUrl("invalid HTTP redirect target".into()))?;
        url.set_fragment(None);
        let allow_local = policy.allows_local(&url, self.previously_public);
        Ok(NextHop::Follow { url, allow_local })
    }
}

pub(super) fn check_http_target(url: &Url, allow_local: bool) -> Result<(), TrackerError> {
    if !matches!(url.scheme(), "http" | "https") {
        return Err(TrackerError::BadUrl(
            "HTTP tracker requires http or https".into(),
        ));
    }
    let public = match url.host() {
        Some(Host::Ipv4(ip)) => is_public_ip(ip.into()),
        Some(Host::Ipv6(ip)) => is_public_ip(ip.into()),
        // Domains are checked by the connector's resolver, with no second lookup.
        Some(Host::Domain(_)) => true,
        None => return Err(TrackerError::BadUrl("HTTP tracker needs a host".into())),
    };
    if url.port() == Some(0) {
        return Err(TrackerError::BadUrl(
            "HTTP tracker needs a nonzero port".into(),
        ));
    }
    if allow_local || public {
        Ok(())
    } else {
        Err(TrackerError::Network(
            "non-public tracker address blocked".into(),
        ))
    }
}

fn redirect_location(response: &Response) -> Result<Option<&str>, TrackerError> {
    if !matches!(
        response.status(),
        StatusCode::MOVED_PERMANENTLY
            | StatusCode::FOUND
            | StatusCode::SEE_OTHER
            | StatusCode::TEMPORARY_REDIRECT
            | StatusCode::PERMANENT_REDIRECT
    ) {
        return Ok(None);
    }
    response
        .headers()
        .get(LOCATION)
        .map(|location| {
            std::str::from_utf8(location.as_bytes())
                .map_err(|_| TrackerError::BadUrl("invalid HTTP redirect location".into()))
        })
        .transpose()
}

pub(super) fn http_err(error: reqwest::Error) -> TrackerError {
    if error.is_timeout() {
        return TrackerError::Timeout;
    }
    let sources = || std::iter::successors(error.source(), |&source| source.source());
    if sources().any(|source| source.is::<NoAddressForFamily>()) {
        return TrackerError::NoAddressForFamily;
    }
    // Do not retain the URL or format the dependency's source chain. Both can
    // contain credentials, the tracker path or the announce query.
    let message = if error.is_builder() {
        "HTTP client or request construction failed"
    } else if error.is_dns() {
        "tracker DNS lookup failed or yielded no permitted address"
    } else if sources().any(|source| {
        source
            .downcast_ref::<io::Error>()
            .is_some_and(|error| error.kind() == io::ErrorKind::ConnectionRefused)
    }) {
        "HTTP connection refused"
    } else if error.is_connect() {
        "HTTP connection failed"
    } else if error.is_body() || error.is_decode() {
        "HTTP response body failed"
    } else {
        "HTTP request failed"
    };
    TrackerError::Network(message.into())
}

fn bound_error(error: BoundError) -> TrackerError {
    let message = match error {
        BoundError::Closed => return TrackerError::NetworkClosed,
        BoundError::NoAddressForFamily => return TrackerError::NoAddressForFamily,
        BoundError::Dns(ref source) if source.is::<NoAddressForFamily>() => {
            return TrackerError::NoAddressForFamily;
        }
        BoundError::Connect(ref source) if source.kind() == io::ErrorKind::ConnectionRefused => {
            "HTTP connection refused"
        }
        BoundError::Connect(_) | BoundError::Tls(_) => "HTTP connection failed",
        BoundError::Dns(_) => "tracker DNS lookup failed or yielded no permitted address",
        BoundError::Request => "HTTP client or request construction failed",
        BoundError::Http(_) => "HTTP request failed",
    };
    TrackerError::Network(message.into())
}

pub(super) fn body_error(error: BodyError) -> TrackerError {
    match error {
        BodyError::Reqwest(error) => http_err(error),
        BodyError::Bound(BoundError::Http(_)) => {
            TrackerError::Network("HTTP response body failed".into())
        }
        BodyError::Bound(error) => bound_error(error),
    }
}

#[cfg(test)]
mod tests {
    use super::super::tests::LAN_POLICY;
    use super::*;

    #[test]
    fn public_redirect_disallows_local_targets_even_with_opt_in() {
        // The first URL has a host name; origin classification comes from the peer IP.
        let initial = Url::parse("https://tracker.example/announce").unwrap();
        let mut redirects = Redirects {
            remaining: 2,
            previously_public: false,
        };
        let NextHop::Follow { url, allow_local } = redirects
            .on_response(
                &initial,
                Some("/next"),
                Some(([8, 8, 8, 8], 443).into()),
                LAN_POLICY,
            )
            .unwrap()
        else {
            panic!("expected a redirect");
        };
        assert!(!allow_local);
        let NextHop::Follow { url, allow_local } = redirects
            .on_response(
                &url,
                Some("http://127.0.0.1/announce"),
                Some(([1, 1, 1, 1], 443).into()),
                LAN_POLICY,
            )
            .unwrap()
        else {
            panic!("expected a redirect");
        };
        assert!(!allow_local);
        assert!(check_http_target(&url, allow_local).is_err());
    }

    #[test]
    fn nat64_redirect_origin_uses_the_embedded_ipv4_address() {
        let initial = Url::parse("https://tracker.example/announce").unwrap();
        let local = Url::parse("http://127.0.0.1/announce").unwrap();
        let mut redirects = Redirects {
            remaining: 1,
            previously_public: false,
        };
        let NextHop::Follow { url, allow_local } = redirects
            .on_response(
                &initial,
                Some(local.as_str()),
                Some("[64:ff9b::808:808]:443".parse().unwrap()),
                TrackerPolicy::default(),
            )
            .unwrap()
        else {
            panic!("expected a redirect");
        };
        assert!(!allow_local);
        assert!(check_http_target(&url, allow_local).is_err());
    }

    #[test]
    fn local_to_public_redirect_reports_the_final_source() {
        let local = Url::parse("http://127.0.0.1/announce").unwrap();
        let mut redirects = Redirects {
            remaining: 1,
            previously_public: false,
        };
        let NextHop::Follow { url, allow_local } = redirects
            .on_response(
                &local,
                Some("https://tracker.example/announce"),
                Some(([127, 0, 0, 1], 80).into()),
                LAN_POLICY,
            )
            .unwrap()
        else {
            panic!("expected a redirect");
        };
        assert!(allow_local);
        assert!(matches!(
            redirects.on_response(&url, None, Some(([8, 8, 8, 8], 443).into()), LAN_POLICY),
            Ok(NextHop::Complete(HttpTrackerSource::Public))
        ));
        assert!(matches!(
            redirects.on_response(&url, None, None, LAN_POLICY),
            Ok(NextHop::Complete(HttpTrackerSource::Unknown))
        ));
    }
}
