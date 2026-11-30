//! SOCKS5 and HTTP CONNECT proxy support for peers, HTTP(S) trackers and web seeds.
//!
//! Peers: every outgoing TCP connection is tunnelled with `nt_net::socks5::connect` or
//! `nt_net::http_proxy::connect`, with the peer's address as the target. The IP filter, the
//! connection budget and the connect rate apply before the dial, as for a direct one.
//!
//! HTTP(S) trackers and web seeds go through reqwest's own proxy support (`socks5h://` or
//! `http://`), because their HTTP clients are reqwest's. An HTTP proxy gets the absolute-URI
//! form for `http://` targets and `CONNECT` for `https://` ones (reqwest's behaviour); a SOCKS5
//! proxy gets `CONNECT` and the host name, which the proxy resolves.
//!
//! Destination policy (the SSRF checks of the tracker and web seed clients) applies to the
//! *target*, never to the proxy: a literal IP target is checked exactly as without a proxy,
//! and the proxy itself may be on loopback or the LAN. A host *name* is sent to the proxy
//! unresolved (so the DNS lookup does not leak), which means its resolved address cannot be
//! checked here: the policy trusts the proxy to resolve names the way the user wants. The
//! connection's peer address is the proxy's, so redirects never inherit "local" permissions
//! from it.
//!
//! With [`ProxyConfig::force_proxy`] nothing may leave except through the proxy: the TCP
//! listener, uTP, DHT, LSD, port mapping, holepunching and UDP trackers are switched off
//! (see [`apply_force`]). UDP ASSOCIATE for DHT and uTP is a possible follow-up.

use std::fmt;
use std::io;
use std::net::SocketAddr;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use nt_net::http_proxy::{self, ReplyError as HttpReply};
use nt_net::socks5::{self, CodecError as SocksCodec, TargetAddr};
use tokio::net::TcpStream;
use url::Url;

use crate::config::{SessionConfig, UtpPolicy};

/// Which kind of proxy to use.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ProxyKind {
    /// No proxy: every connection is direct.
    #[default]
    None,
    /// SOCKS5 (RFC 1928, with RFC 1929 username/password).
    Socks5,
    /// HTTP proxy with `CONNECT` (and Basic authentication).
    Http,
}

/// Proxy settings of a session.
///
/// The credentials are never logged: `Debug` prints them as `<redacted>`.
#[derive(Clone, PartialEq, Eq)]
pub struct ProxyConfig {
    /// Proxy type; [`ProxyKind::None`] disables everything else here.
    pub kind: ProxyKind,
    /// Proxy host: an IP address or a name (resolved once, when the session starts).
    pub host: String,
    /// Proxy port.
    pub port: u16,
    /// Proxy user name; needs `password` too.
    pub username: Option<String>,
    /// Proxy password. Held in memory in clear.
    pub password: Option<String>,
    /// Send outgoing peer connections (TCP) through the proxy.
    pub peers: bool,
    /// Send HTTP(S) tracker requests through the proxy. UDP trackers cannot be proxied (see the
    /// module docs): they stay direct, unless [`Self::force_proxy`] turns them off.
    pub trackers: bool,
    /// Send web seed requests through the proxy.
    pub web_seeds: bool,
    /// Leak nothing: implies `peers`, `trackers` and `web_seeds`, refuses incoming
    /// connections (no TCP listener) and turns off uTP, DHT, LSD, port mapping, holepunching
    /// and UDP trackers. A session with this set and no proxy kind fails to start.
    pub force_proxy: bool,
}

impl Default for ProxyConfig {
    fn default() -> Self {
        Self {
            kind: ProxyKind::None,
            host: String::new(),
            port: 0,
            username: None,
            password: None,
            peers: true,
            trackers: true,
            web_seeds: true,
            force_proxy: false,
        }
    }
}

impl fmt::Debug for ProxyConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let redact = |v: &Option<String>| v.as_ref().map(|_| "<redacted>");
        f.debug_struct("ProxyConfig")
            .field("kind", &self.kind)
            .field("host", &self.host)
            .field("port", &self.port)
            .field("username", &redact(&self.username))
            .field("password", &redact(&self.password))
            .field("peers", &self.peers)
            .field("trackers", &self.trackers)
            .field("web_seeds", &self.web_seeds)
            .field("force_proxy", &self.force_proxy)
            .finish()
    }
}

/// Switches off everything that would not go through the proxy, for `force_proxy`.
pub(crate) fn apply_force(cfg: &mut SessionConfig) {
    if !cfg.proxy.force_proxy {
        return;
    }
    cfg.proxy.peers = true;
    cfg.proxy.trackers = true;
    cfg.proxy.web_seeds = true;
    if cfg.listen_addr.take().is_some() {
        tracing::info!("force_proxy: not listening for incoming connections");
    }
    cfg.utp = UtpPolicy::Disabled;
    cfg.enable_dht = false;
    cfg.enable_lsd = false;
    cfg.enable_portmap = false;
    cfg.portmap_udp = false;
    cfg.enable_holepunch = false;
}

/// How long a proxy-authentication warning stays quiet after it was logged.
const AUTH_WARN_INTERVAL: Duration = Duration::from_secs(60);

/// A validated proxy, ready to dial through.
pub(crate) struct Proxy {
    kind: ProxyKind,
    addr: SocketAddr,
    socks: Option<socks5::Credentials>,
    http: Option<http_proxy::Credentials>,
    /// The proxy as a reqwest proxy (carries the credentials), for trackers and web seeds.
    reqwest: reqwest::Proxy,
    pub(crate) peers: bool,
    pub(crate) trackers: bool,
    pub(crate) web_seeds: bool,
    last_auth_warn: Mutex<Option<Instant>>,
}

impl fmt::Debug for Proxy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Proxy")
            .field("kind", &self.kind)
            .field("addr", &self.addr)
            .finish_non_exhaustive()
    }
}

/// Percent-encodes everything but the RFC 3986 unreserved characters.
fn percent_encode(text: &str) -> String {
    use fmt::Write as _;
    let mut out = String::with_capacity(text.len());
    for b in text.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~') {
            out.push(char::from(b));
        } else {
            let _ = write!(out, "%{b:02X}");
        }
    }
    out
}

fn invalid(msg: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, msg.to_owned())
}

impl Proxy {
    /// Validates `cfg` and resolves the proxy host. `Ok(None)` when no proxy is configured.
    ///
    /// # Errors
    /// An unusable configuration (no host or port, half a credential pair, a field the
    /// protocol cannot carry, `force_proxy` without a proxy) or a proxy name that does not
    /// resolve.
    pub(crate) async fn start(cfg: &ProxyConfig) -> io::Result<Option<Self>> {
        if cfg.kind == ProxyKind::None {
            if cfg.force_proxy {
                return Err(invalid("force_proxy needs a proxy"));
            }
            return Ok(None);
        }
        if cfg.host.trim().is_empty() || cfg.port == 0 {
            return Err(invalid("proxy needs a host and a port"));
        }
        let creds = match (&cfg.username, &cfg.password) {
            (None, None) => None,
            (Some(u), Some(p)) => Some((u.as_str(), p.as_str())),
            _ => {
                return Err(invalid(
                    "proxy credentials need both user name and password",
                ));
            }
        };
        let host = cfg
            .host
            .trim()
            .trim_start_matches('[')
            .trim_end_matches(']');
        let addr = match host.parse::<std::net::IpAddr>() {
            Ok(ip) => SocketAddr::new(ip, cfg.port),
            Err(_) => tokio::net::lookup_host((host, cfg.port))
                .await?
                .next()
                .ok_or_else(|| invalid("proxy host does not resolve"))?,
        };
        let (socks, http) = match creds {
            None => (None, None),
            Some((u, p)) => (
                Some(
                    socks5::Credentials::new(u, p)
                        .map_err(|_| invalid("SOCKS5 credentials must be 1-255 bytes each"))?,
                ),
                Some(
                    http_proxy::Credentials::new(u, p)
                        .map_err(|_| invalid("invalid HTTP proxy credentials"))?,
                ),
            ),
        };
        // The proxy goes to reqwest as an address, so no name lookup of it runs through the
        // trackers' or web seeds' address-filtering resolvers.
        let scheme = if cfg.kind == ProxyKind::Socks5 {
            "socks5h"
        } else {
            "http"
        };
        // reqwest percent-decodes the user info of the proxy URL, so every byte that is not
        // unreserved is encoded here, `%` included (a password like "a%41" must stay as typed).
        let userinfo = creds
            .map(|(u, p)| format!("{}:{}@", percent_encode(u), percent_encode(p)))
            .unwrap_or_default();
        let url = Url::parse(&format!("{scheme}://{userinfo}{addr}"))
            .map_err(|_| invalid("proxy address is not usable"))?;
        let reqwest = reqwest::Proxy::all(url).map_err(|_| invalid("proxy is not usable"))?;
        Ok(Some(Self {
            kind: cfg.kind,
            addr,
            socks,
            http,
            reqwest,
            peers: cfg.peers || cfg.force_proxy,
            trackers: cfg.trackers || cfg.force_proxy,
            web_seeds: cfg.web_seeds || cfg.force_proxy,
            last_auth_warn: Mutex::new(None),
        }))
    }

    /// The proxy for reqwest clients (trackers, web seeds).
    pub(crate) fn reqwest(&self) -> reqwest::Proxy {
        self.reqwest.clone()
    }

    /// Opens a TCP tunnel to `target` through the proxy. The timeout covers the dial to the
    /// proxy and the whole handshake. A failure is an ordinary dial failure for the caller.
    pub(crate) async fn connect(
        &self,
        target: SocketAddr,
        timeout: Duration,
    ) -> io::Result<TcpStream> {
        let target = TargetAddr::Ip(target.ip(), target.port());
        match self.kind {
            ProxyKind::Socks5 => socks5::connect(self.addr, self.socks.clone(), target, timeout)
                .await
                .map_err(|e| {
                    use socks5::Socks5Error as E;
                    match e {
                        E::Io(e) => e,
                        E::Timeout => io::ErrorKind::TimedOut.into(),
                        E::Protocol(
                            c @ (SocksCodec::AuthRejected(_) | SocksCodec::NoAcceptableMethods),
                        ) => {
                            self.warn_auth();
                            io::Error::new(io::ErrorKind::PermissionDenied, c)
                        }
                        other => io::Error::other(other),
                    }
                }),
            ProxyKind::Http => {
                let (stream, prefetched) =
                    http_proxy::connect(self.addr, target, self.http.clone(), timeout)
                        .await
                        .map_err(|e| {
                            use http_proxy::{CodecError as C, HttpProxyError as E};
                            match e {
                                E::Io(e) => e,
                                E::Timeout => io::ErrorKind::TimedOut.into(),
                                E::Protocol(c @ C::Reply(HttpReply::ProxyAuthRequired { .. })) => {
                                    self.warn_auth();
                                    io::Error::new(io::ErrorKind::PermissionDenied, c)
                                }
                                other => io::Error::other(other),
                            }
                        })?;
                // We speak first on every peer connection, so nothing may arrive before our
                // handshake; bytes there would be lost to the caller.
                if prefetched.is_empty() {
                    Ok(stream)
                } else {
                    Err(io::Error::other("proxy sent data before the handshake"))
                }
            }
            ProxyKind::None => Err(io::Error::other("no proxy")),
        }
    }

    /// Logs a rejected login at most once a minute (every dial would repeat it).
    fn warn_auth(&self) {
        let mut last = self
            .last_auth_warn
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let now = Instant::now();
        if last.is_none_or(|t| now.duration_since(t) >= AUTH_WARN_INTERVAL) {
            *last = Some(now);
            tracing::warn!(proxy = %self.addr, "the proxy rejected our credentials");
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn debug_redacts_credentials() {
        let cfg = ProxyConfig {
            kind: ProxyKind::Socks5,
            host: "127.0.0.1".into(),
            port: 1080,
            username: Some("alice-user".into()),
            password: Some("s3cret-pass".into()),
            ..ProxyConfig::default()
        };
        let text = format!(
            "{cfg:?} {:?}",
            SessionConfig {
                proxy: cfg.clone(),
                ..SessionConfig::default()
            }
        );
        assert!(
            !text.contains("alice-user") && !text.contains("s3cret-pass"),
            "{text}"
        );
        assert!(text.contains("<redacted>"));
    }

    #[tokio::test]
    async fn rejects_unusable_settings() {
        let base = ProxyConfig {
            kind: ProxyKind::Http,
            host: "127.0.0.1".into(),
            port: 8080,
            ..ProxyConfig::default()
        };
        assert!(Proxy::start(&base).await.unwrap().is_some());
        let half = ProxyConfig {
            username: Some("u".into()),
            ..base.clone()
        };
        assert!(Proxy::start(&half).await.is_err());
        let no_port = ProxyConfig {
            port: 0,
            ..base.clone()
        };
        assert!(Proxy::start(&no_port).await.is_err());
        let forced_none = ProxyConfig {
            force_proxy: true,
            ..ProxyConfig::default()
        };
        assert!(Proxy::start(&forced_none).await.is_err());
        assert!(
            Proxy::start(&ProxyConfig::default())
                .await
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn force_turns_the_leaks_off() {
        let mut cfg = SessionConfig {
            proxy: ProxyConfig {
                force_proxy: true,
                peers: false,
                ..ProxyConfig::default()
            },
            ..SessionConfig::default()
        };
        apply_force(&mut cfg);
        assert!(cfg.listen_addr.is_none());
        assert_eq!(cfg.utp, UtpPolicy::Disabled);
        assert!(!cfg.enable_dht && !cfg.enable_lsd && !cfg.enable_portmap && !cfg.enable_holepunch);
        assert!(cfg.proxy.peers && cfg.proxy.trackers && cfg.proxy.web_seeds);
    }

    #[tokio::test]
    async fn credentials_survive_the_proxy_url_round_trip() {
        let cfg = ProxyConfig {
            kind: ProxyKind::Socks5,
            host: "127.0.0.1".into(),
            port: 1080,
            username: Some("al!ice@x/y%".into()),
            password: Some("s3:cr@et/?#%41 \u{e9}".into()),
            ..ProxyConfig::default()
        };
        let proxy = Proxy::start(&cfg).await.unwrap().unwrap();
        // The URL reqwest receives decodes back to exactly what was configured.
        let text = format!("{:?}", proxy.reqwest());
        let user = text
            .split("username: \"")
            .nth(1)
            .unwrap()
            .split('"')
            .next()
            .unwrap();
        let pass = text
            .split("password: Some(\"")
            .nth(1)
            .unwrap()
            .split('"')
            .next()
            .unwrap();
        let dec = |s: &str| {
            let mut out = Vec::new();
            let b = s.as_bytes();
            let mut i = 0;
            while i < b.len() {
                if b[i] == b'%' {
                    out.push(u8::from_str_radix(&s[i + 1..i + 3], 16).unwrap());
                    i += 3;
                } else {
                    out.push(b[i]);
                    i += 1;
                }
            }
            String::from_utf8(out).unwrap()
        };
        assert_eq!(dec(user), "al!ice@x/y%");
        assert_eq!(dec(pass), "s3:cr@et/?#%41 \u{e9}");
    }
}
