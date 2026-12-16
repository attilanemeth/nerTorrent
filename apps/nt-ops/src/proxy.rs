//! Proxy settings for application hosts and clients.
//!
//! A host stores a full [`ProxySettings`], including the password. Clients only ever see a
//! [`ProxyView`], which reports whether a password is saved but never the password itself.
//! Clients change the proxy with a partial [`ProxyUpdate`], which a host merges into its
//! stored settings with [`apply_proxy_update`]. The merge is pure: it does no I/O and no
//! network probe, so it can run inside a host's serialized settings writer.

use std::fmt;
use std::net::{IpAddr, Ipv6Addr};

use nt_engine::{NetworkInterface, ProxyKind, ProxySettings};
use serde::{Deserialize, Serialize};

/// Longest accepted host name (RFC 1035 presentation form without the trailing dot).
const MAX_HOST_LEN: usize = 253;
/// The SOCKS5 username/password method (RFC 1929) carries each field in 1 to 255 bytes.
const MAX_CREDENTIAL_BYTES: usize = 255;

const BINDING_CONFLICT: &str = "Network interface binding and proxy settings cannot be combined. Choose Any interface or disable the proxy.";

/// The client-visible part of [`ProxySettings`]. The password is never included.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProxyView {
    /// Proxy protocol; `none` means the proxy is off.
    pub kind: ProxyKind,
    /// Proxy host name or IP address (may be kept while the proxy is off).
    pub host: String,
    /// Proxy port; 0 when none was configured.
    pub port: u16,
    /// Saved username, if any.
    pub username: Option<String>,
    /// Whether a password is saved.
    pub password_set: bool,
    /// Outgoing peer connections use the proxy.
    pub peers: bool,
    /// HTTP(S) tracker requests use the proxy.
    pub trackers: bool,
    /// Web seed requests use the proxy.
    pub web_seeds: bool,
    /// Everything goes through the proxy; features that cannot are turned off.
    pub force_proxy: bool,
}

impl From<&ProxySettings> for ProxyView {
    fn from(proxy: &ProxySettings) -> Self {
        Self {
            kind: proxy.kind,
            host: proxy.host.clone(),
            port: proxy.port,
            username: proxy.username.clone(),
            password_set: proxy.password.is_some(),
            peers: proxy.peers,
            trackers: proxy.trackers,
            web_seeds: proxy.web_seeds,
            force_proxy: proxy.force_proxy,
        }
    }
}

/// A partial proxy change. Omitted and `null` fields keep the stored value.
///
/// Password rules: an omitted, `null` or empty `password` keeps the saved password, a
/// non-empty one replaces it, and `clear_password` removes both the password and the
/// username. Combining `clear_password` with a new password or username is an error.
#[derive(Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProxyUpdate {
    /// New proxy protocol. `none` turns the proxy and force mode off and keeps the rest.
    pub kind: Option<ProxyKind>,
    /// New host name or IP address.
    pub host: Option<String>,
    /// New port (1 to 65535).
    pub port: Option<u16>,
    /// New username; an empty string removes it.
    pub username: Option<String>,
    /// New password; `null` and an empty string keep the saved one.
    pub password: Option<String>,
    /// Remove the saved password and username.
    #[serde(default)]
    pub clear_password: bool,
    /// Route outgoing peer connections through the proxy.
    pub peers: Option<bool>,
    /// Route HTTP(S) tracker requests through the proxy.
    pub trackers: Option<bool>,
    /// Route web seed requests through the proxy.
    pub web_seeds: Option<bool>,
    /// Turn force mode on or off.
    pub force_proxy: Option<bool>,
}

impl fmt::Debug for ProxyUpdate {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let redact = |v: &Option<String>| v.as_ref().map(|_| "<redacted>");
        f.debug_struct("ProxyUpdate")
            .field("kind", &self.kind)
            .field("host", &self.host)
            .field("port", &self.port)
            .field("username", &redact(&self.username))
            .field("password", &redact(&self.password))
            .field("clear_password", &self.clear_password)
            .field("peers", &self.peers)
            .field("trackers", &self.trackers)
            .field("web_seeds", &self.web_seeds)
            .field("force_proxy", &self.force_proxy)
            .finish()
    }
}

/// Merges `update` into `current` and validates the result.
///
/// `binding` is the final network interface selection: a restricted binding and a proxy
/// cannot be combined. The error messages never contain credentials.
///
/// # Errors
/// The merged settings are not usable (see [`validate_proxy`]), the update clears and sets
/// credentials at once, or a saved password would be sent to a different proxy server
/// without a new password or `clear_password`.
pub fn apply_proxy_update(
    current: &ProxySettings,
    update: ProxyUpdate,
    binding: &NetworkInterface,
) -> Result<ProxySettings, String> {
    let sets_credentials = update.username.is_some() || update.password.is_some();
    let new_password = update.password.filter(|password| !password.is_empty());
    let new_username = update.username;
    if update.clear_password
        && (new_password.is_some() || new_username.as_deref().is_some_and(|u| !u.is_empty()))
    {
        return Err("Cannot clear and set the proxy credentials in one update.".into());
    }
    let mut next = current.clone();
    if let Some(kind) = update.kind {
        next.kind = kind;
    }
    if let Some(host) = update.host {
        next.host = host.trim().to_owned();
    }
    if let Some(port) = update.port {
        next.port = port;
    }
    if let Some(peers) = update.peers {
        next.peers = peers;
    }
    if let Some(trackers) = update.trackers {
        next.trackers = trackers;
    }
    if let Some(web_seeds) = update.web_seeds {
        next.web_seeds = web_seeds;
    }
    if let Some(force) = update.force_proxy {
        next.force_proxy = force;
    }
    if next.kind == ProxyKind::None {
        if update.force_proxy == Some(true) {
            return Err("Force proxy needs a proxy.".into());
        }
        next.force_proxy = false;
    }
    let credentials_replaced = update.clear_password || new_password.is_some();
    if update.clear_password {
        next.username = None;
        next.password = None;
    }
    if let Some(username) = new_username.filter(|_| !update.clear_password) {
        next.username = Some(username).filter(|name| !name.is_empty());
    }
    if let Some(password) = new_password {
        next.password = Some(password);
    }
    // A saved password must not be redirected to another server by an edit that cannot
    // read it back: the editor has to retype it or clear it.
    let redirected = next.kind != ProxyKind::None
        && (next.kind != current.kind
            || next.host != current.host.trim()
            || next.port != current.port);
    if redirected && current.password.is_some() && !credentials_replaced {
        return Err(
            "Changing the proxy type, host or port needs a new password or Clear saved credentials."
                .into(),
        );
    }
    if next.kind != ProxyKind::None || sets_credentials {
        validate_proxy(&next, binding)?;
    }
    Ok(next)
}

/// Checks that `proxy` can be started, mirroring the engine's startup constraints.
///
/// A disabled proxy (`kind: none`) is always valid. An active one needs a host name or IP
/// address (no URL, user info, path or port), a port from 1 to 65535, either both or neither
/// credential (1 to 255 bytes each, no control characters, no `:` in the username), and an
/// unrestricted network interface. No DNS lookup or connection is attempted.
///
/// # Errors
/// A message naming the first problem. It never contains credential values.
pub fn validate_proxy(proxy: &ProxySettings, binding: &NetworkInterface) -> Result<(), String> {
    if proxy.kind == ProxyKind::None {
        return if proxy.force_proxy {
            Err("Force proxy needs a proxy.".into())
        } else {
            Ok(())
        };
    }
    validate_host(&proxy.host)?;
    if proxy.port == 0 {
        return Err("The proxy port must be between 1 and 65535.".into());
    }
    match (&proxy.username, &proxy.password) {
        (None, None) => {}
        (Some(username), Some(password)) => {
            validate_credential("username", username)?;
            validate_credential("password", password)?;
            if username.contains(':') {
                return Err("The proxy username cannot contain a colon.".into());
            }
        }
        _ => return Err("Proxy authentication needs both a username and a password.".into()),
    }
    if *binding != NetworkInterface::Any {
        return Err(BINDING_CONFLICT.into());
    }
    Ok(())
}

fn validate_credential(name: &str, value: &str) -> Result<(), String> {
    if value.is_empty() || value.len() > MAX_CREDENTIAL_BYTES {
        return Err(format!(
            "The proxy {name} must be 1 to {MAX_CREDENTIAL_BYTES} bytes."
        ));
    }
    if value.chars().any(|c| c.is_ascii_control()) {
        return Err(format!(
            "The proxy {name} cannot contain control characters."
        ));
    }
    Ok(())
}

fn validate_host(host: &str) -> Result<(), String> {
    let invalid = || {
        Err(
            "Enter the proxy as a host name or IP address, without a scheme, path or port."
                .to_owned(),
        )
    };
    let host = host.trim();
    if host.is_empty() {
        return Err("Enter the proxy host.".into());
    }
    if let Some(inner) = host.strip_prefix('[') {
        return match inner.strip_suffix(']') {
            Some(address) if address.parse::<Ipv6Addr>().is_ok() => Ok(()),
            _ => invalid(),
        };
    }
    if host.parse::<IpAddr>().is_ok() {
        return Ok(());
    }
    if host.len() > MAX_HOST_LEN {
        return invalid();
    }
    let name = host.strip_suffix('.').unwrap_or(host);
    let label_ok = |label: &str| {
        !label.is_empty()
            && label.len() <= 63
            && label
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
            && !label.starts_with('-')
            && !label.ends_with('-')
    };
    if name.split('.').all(label_ok) {
        Ok(())
    } else {
        invalid()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SENTINEL: &str = "sentinel-pw-7f3a";

    fn active() -> ProxySettings {
        ProxySettings {
            kind: ProxyKind::Socks5,
            host: "proxy.example".into(),
            port: 1080,
            username: Some("alice".into()),
            password: Some(SENTINEL.into()),
            ..ProxySettings::default()
        }
    }

    fn update(json: &str) -> ProxyUpdate {
        serde_json::from_str(json).unwrap()
    }

    fn apply(current: &ProxySettings, json: &str) -> Result<ProxySettings, String> {
        apply_proxy_update(current, update(json), &NetworkInterface::Any)
    }

    #[test]
    fn proxy_view_never_serializes_password() {
        let view = ProxyView::from(&active());
        let json = serde_json::to_string(&view).unwrap();
        assert!(!json.contains("password\""), "{json}");
        assert!(!json.contains(SENTINEL));
        assert!(!format!("{view:?}").contains(SENTINEL));
        let value = serde_json::to_value(&view).unwrap();
        assert_eq!(value["password_set"], true);
        assert_eq!(value["username"], "alice");
        let off = ProxyView::from(&ProxySettings::default());
        assert!(!off.password_set);
        let pending = update(&format!(r#"{{"password":"{SENTINEL}"}}"#));
        assert!(!format!("{pending:?}").contains(SENTINEL));
    }

    #[test]
    fn proxy_password_keep_replace_clear() {
        let current = active();
        for json in [
            r#"{}"#,
            r#"{"password":null}"#,
            r#"{"password":""}"#,
            r#"{"peers":false}"#,
        ] {
            let next = apply(&current, json).unwrap();
            assert_eq!(next.password.as_deref(), Some(SENTINEL), "{json}");
            assert_eq!(next.username.as_deref(), Some("alice"));
        }
        let next = apply(&current, r#"{"password":" new pass "}"#).unwrap();
        assert_eq!(next.password.as_deref(), Some(" new pass "));
        let next = apply(&current, r#"{"kind":"none","clear_password":true}"#).unwrap();
        assert_eq!((next.username, next.password), (None, None));
        assert_eq!(next.kind, ProxyKind::None);
        for json in [
            r#"{"clear_password":true,"password":"x"}"#,
            r#"{"clear_password":true,"username":"bob"}"#,
        ] {
            let error = apply(&current, json).unwrap_err();
            assert!(error.contains("Cannot clear and set"), "{error}");
        }
        // Clearing an active proxy's credentials is fine; only the pair rule applies.
        let next = apply(&current, r#"{"clear_password":true}"#).unwrap();
        assert_eq!((next.username, next.password), (None, None));
        // A username alone, or a lone new password without a username, is half a pair.
        assert!(apply(&current, r#"{"username":""}"#).is_err());
        let mut anonymous = active();
        anonymous.username = None;
        anonymous.password = None;
        assert!(apply(&anonymous, r#"{"password":"x"}"#).is_err());
        let next = apply(&anonymous, r#"{"username":"bob","password":"x"}"#).unwrap();
        assert_eq!(next.username.as_deref(), Some("bob"));
    }

    #[test]
    fn proxy_saved_password_cannot_be_redirected() {
        let current = active();
        for json in [
            r#"{"host":"other.example"}"#,
            r#"{"port":1081}"#,
            r#"{"kind":"http"}"#,
        ] {
            let error = apply(&current, json).unwrap_err();
            assert!(error.contains("new password"), "{json}: {error}");
            assert!(!error.contains(SENTINEL));
        }
        let moved = apply(&current, r#"{"host":"other.example","password":"fresh"}"#).unwrap();
        assert_eq!(moved.password.as_deref(), Some("fresh"));
        let moved = apply(
            &current,
            r#"{"host":"other.example","clear_password":true}"#,
        )
        .unwrap();
        assert_eq!(moved.password, None);
        // Retyping the same address, or switching the proxy off, is not a redirect.
        assert!(apply(&current, r#"{"host":" proxy.example ","port":1080}"#).is_ok());
        assert!(apply(&current, r#"{"kind":"none"}"#).is_ok());
    }

    #[test]
    fn proxy_kind_none_keeps_address_and_drops_force() {
        let mut current = active();
        current.force_proxy = true;
        let off = apply(&current, r#"{"kind":"none"}"#).unwrap();
        assert_eq!(off.kind, ProxyKind::None);
        assert!(!off.force_proxy);
        assert_eq!((off.host.as_str(), off.port), ("proxy.example", 1080));
        assert_eq!(off.password.as_deref(), Some(SENTINEL));
        assert!(apply(&current, r#"{"kind":"none","force_proxy":true}"#).is_err());
        assert!(apply(&ProxySettings::default(), r#"{"force_proxy":true}"#).is_err());
        assert!(apply(&ProxySettings::default(), r#"{"peers":false}"#).is_ok());
    }

    #[test]
    fn proxy_validation_matches_session_constraints() {
        let base = ProxySettings {
            kind: ProxyKind::Http,
            host: "proxy.example".into(),
            port: 8080,
            ..ProxySettings::default()
        };
        let check = |edit: &dyn Fn(&mut ProxySettings)| {
            let mut proxy = base.clone();
            edit(&mut proxy);
            validate_proxy(&proxy, &NetworkInterface::Any)
        };
        assert!(check(&|_| {}).is_ok());
        for host in [
            "10.0.0.1",
            "::1",
            "[2001:db8::1]",
            "proxy_1.local",
            "a.b-c.example.",
        ] {
            assert!(check(&|p| p.host = host.into()).is_ok(), "{host}");
        }
        for host in [
            "",
            "  ",
            "http://proxy.example",
            "proxy.example:8080",
            "user@proxy.example",
            "proxy.example/path",
            "[::1",
            "[proxy.example]",
            "-bad.example",
            "a..b",
            "bad host",
            "prøxy.example",
            "[::1]:1080",
        ] {
            assert!(check(&|p| p.host = host.into()).is_err(), "{host:?}");
        }
        assert!(check(&|p| p.host = "a".repeat(64)).is_err());
        assert!(check(&|p| p.port = 0).is_err());
        assert!(check(&|p| p.port = 65535).is_ok());
        let creds = |u: &str, p: &str| {
            let (u, p) = (u.to_owned(), p.to_owned());
            check(&move |proxy| {
                proxy.username = Some(u.clone());
                proxy.password = Some(p.clone());
            })
        };
        assert!(creds("alice", "pw").is_ok());
        assert!(creds(&"u".repeat(255), &"p".repeat(255)).is_ok());
        assert!(creds(&"u".repeat(256), "p").is_err());
        assert!(creds("u", &"p".repeat(256)).is_err());
        // 128 two-byte characters exceed 255 bytes.
        assert!(creds("u", &"é".repeat(128)).is_err());
        assert!(creds("u", &"é".repeat(127)).is_ok());
        assert!(creds("", "p").is_err());
        assert!(creds("u", "").is_err());
        assert!(creds("a:b", "p").is_err());
        assert!(creds("a\nb", "p").is_err());
        assert!(creds("a", "p\u{7f}").is_err());
        assert!(creds("a", "p:q").is_ok());
        assert!(check(&|p| p.username = Some("only".into())).is_err());
        assert!(check(&|p| p.password = Some("only".into())).is_err());
        assert!(check(&|p| p.force_proxy = true).is_ok());
        let off = ProxySettings {
            force_proxy: true,
            ..ProxySettings::default()
        };
        assert!(validate_proxy(&off, &NetworkInterface::Any).is_err());
        assert!(validate_proxy(&ProxySettings::default(), &NetworkInterface::Any).is_ok());
    }

    #[test]
    fn proxy_binding_conflict_is_rejected_for_the_final_state() {
        let wg = NetworkInterface::Interface("wg0".into());
        let error = apply_proxy_update(
            &ProxySettings::default(),
            update(r#"{"kind":"socks5","host":"h.example","port":1}"#),
            &wg,
        )
        .unwrap_err();
        assert!(error.contains("cannot be combined"));
        // Switching the proxy off is always allowed with a restricted binding.
        assert!(
            apply_proxy_update(&ProxySettings::default(), update(r#"{"peers":false}"#), &wg)
                .is_ok()
        );
    }

    #[test]
    fn proxy_update_rejects_unknown_fields_and_wide_ports() {
        assert!(serde_json::from_str::<ProxyUpdate>(r#"{"hots":"x"}"#).is_err());
        assert!(serde_json::from_str::<ProxyUpdate>(r#"{"port":65536}"#).is_err());
        assert!(serde_json::from_str::<ProxyUpdate>(r#"{"kind":"ftp"}"#).is_err());
        assert!(serde_json::from_str::<ProxyUpdate>(r#"{"password_set":true}"#).is_err());
    }
}
