//! Credentials, host validation and failed-login throttle shared with the Transmission RPC.

use std::collections::HashMap;
use std::net::IpAddr;
use std::num::NonZeroU32;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use rand::distr::{Alphanumeric, SampleString};
use ring::rand::SecureRandom as _;
use ring::{pbkdf2, rand as secure_random};
use serde::{Deserialize, Serialize};

const SESSION_ID_LEN: usize = 48;

/// A throttle instance that can be passed to both the RPC and web services.
pub type SharedThrottle = Arc<Mutex<Throttle>>;

/// A salted PBKDF2-HMAC-SHA256 password verifier for persisted desktop credentials.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PasswordHash {
    salt: [u8; 16],
    pbkdf2_sha256: [u8; 32],
}

impl std::fmt::Debug for PasswordHash {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PasswordHash").finish_non_exhaustive()
    }
}

impl PasswordHash {
    const ITERATIONS: NonZeroU32 = NonZeroU32::new(600_000).unwrap();

    /// Creates a new verifier with an independent random salt. Run on a blocking worker.
    ///
    /// # Errors
    /// The system randomness source was unavailable.
    pub fn new(password: &str) -> std::io::Result<Self> {
        let mut salt = [0; 16];
        secure_random::SystemRandom::new()
            .fill(&mut salt)
            .map_err(|_| std::io::Error::other("could not generate a password salt"))?;
        let mut pbkdf2_sha256 = [0; 32];
        pbkdf2::derive(
            pbkdf2::PBKDF2_HMAC_SHA256,
            Self::ITERATIONS,
            &salt,
            password.as_bytes(),
            &mut pbkdf2_sha256,
        );
        Ok(Self {
            salt,
            pbkdf2_sha256,
        })
    }

    /// Verifies a password on a blocking worker.
    #[must_use]
    pub fn verify(&self, password: &[u8]) -> bool {
        pbkdf2::verify(
            pbkdf2::PBKDF2_HMAC_SHA256,
            Self::ITERATIONS,
            &self.salt,
            password,
            &self.pbkdf2_sha256,
        )
        .is_ok()
    }
}

#[derive(Clone)]
enum Password {
    Plain(Vec<u8>),
    Hashed(PasswordHash),
}

/// Basic auth user name and password.
#[derive(Clone)]
pub struct Credentials {
    username: Vec<u8>,
    password: Password,
}

impl std::fmt::Debug for Credentials {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Credentials").finish_non_exhaustive()
    }
}

impl Credentials {
    /// Credentials the client must present.
    #[must_use]
    pub fn new(username: &str, password: &str) -> Self {
        Self {
            username: username.as_bytes().to_vec(),
            password: Password::Plain(password.as_bytes().to_vec()),
        }
    }

    /// Creates credentials from a persisted password verifier.
    #[must_use]
    pub fn from_hash(username: &str, password: PasswordHash) -> Self {
        Self {
            username: username.as_bytes().to_vec(),
            password: Password::Hashed(password),
        }
    }

    /// Checks an `Authorization` header value. Both fields are always compared, and every
    /// byte of both, so the time does not tell how much of a guess was right.
    #[must_use]
    pub fn verify(&self, authorization: Option<&str>) -> bool {
        let parsed = authorization.and_then(parse_basic);
        let (user, pass) = parsed
            .as_ref()
            .map_or((&[][..], &[][..]), |(u, p)| (u.as_slice(), p.as_slice()));
        self.verify_pair(user, pass) & parsed.is_some()
    }

    /// Checks both fields without short-circuiting the comparison.
    #[must_use]
    pub(crate) fn verify_pair(&self, username: &[u8], password: &[u8]) -> bool {
        let valid = match &self.password {
            Password::Plain(expected) => ct_eq(password, expected),
            Password::Hashed(expected) => expected.verify(password),
        };
        ct_eq(username, &self.username) & valid
    }

    pub(crate) fn has_password(&self) -> bool {
        match &self.password {
            Password::Plain(password) => !password.is_empty(),
            Password::Hashed(_) => true,
        }
    }

    pub(crate) fn has_password_hash(&self) -> bool {
        matches!(self.password, Password::Hashed(_))
    }
}

/// Splits an `Authorization: Basic <base64(user:password)>` value.
#[must_use]
pub fn parse_basic(value: &str) -> Option<(Vec<u8>, Vec<u8>)> {
    let (scheme, rest) = value.trim().split_once(' ')?;
    if !scheme.eq_ignore_ascii_case("basic") {
        return None;
    }
    let decoded = STANDARD.decode(rest.trim()).ok()?;
    let colon = decoded.iter().position(|b| *b == b':')?;
    let (user, pass) = decoded.split_at(colon);
    Some((user.to_vec(), pass.get(1..)?.to_vec()))
}

/// Compares two byte strings without an early exit: the loop runs over the longer one and
/// the lengths are folded into the result.
#[must_use]
pub fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    let mut diff = a.len() ^ b.len();
    for i in 0..a.len().max(b.len()) {
        let x = a.get(i).copied().unwrap_or(0);
        let y = b.get(i).copied().unwrap_or(0);
        diff |= usize::from(x ^ y);
    }
    std::hint::black_box(diff) == 0
}

/// The `Host` header without its port, lowercase; `None` for an empty value.
fn host_name(value: &str) -> Option<String> {
    let value = value.trim();
    let host = if let Some(rest) = value.strip_prefix('[') {
        rest.split_once(']')?.0
    } else if value.matches(':').count() > 1 {
        // A bare IPv6 literal without brackets or port.
        value
    } else {
        value.split_once(':').map_or(value, |(h, _)| h)
    };
    (!host.is_empty()).then(|| host.to_ascii_lowercase())
}

/// DNS rebinding guard for servers without auth: only IP literals, `localhost` and the
/// whitelist are accepted. A request without a `Host` header (HTTP/1.0) cannot come from a
/// browser and is let through.
#[must_use]
pub fn host_allowed(host_header: Option<&str>, whitelist: &[String]) -> bool {
    let Some(value) = host_header else {
        return true;
    };
    let Some(host) = host_name(value) else {
        return false;
    };
    host == "localhost"
        || host.parse::<IpAddr>().is_ok()
        || whitelist
            .iter()
            .any(|w| host_name(w).is_some_and(|w| w == host) || w.eq_ignore_ascii_case(&host))
}

const THROTTLE_MAX_FAILURES: u32 = 10;
const THROTTLE_WINDOW: Duration = Duration::from_secs(60);
const THROTTLE_BLOCK: Duration = Duration::from_secs(60);
const THROTTLE_MAX_ENTRIES: usize = 1024;

#[derive(Debug, Clone, Copy)]
struct Failures {
    window_start: Instant,
    count: u32,
    blocked_until: Option<Instant>,
}

/// Failed-login throttle: 10 failures from one IP within a minute block it for a minute.
/// Bounded to 1,024 addresses; time is passed in so it can be tested.
#[derive(Debug, Default)]
pub struct Throttle {
    entries: HashMap<IpAddr, Failures>,
}

impl Throttle {
    /// Whether `ip` is currently blocked.
    #[must_use]
    pub fn is_blocked(&self, ip: IpAddr, now: Instant) -> bool {
        self.entries
            .get(&ip)
            .and_then(|f| f.blocked_until)
            .is_some_and(|until| now < until)
    }

    /// Records a failed login.
    pub fn record_failure(&mut self, ip: IpAddr, now: Instant) {
        if !self.entries.contains_key(&ip) && self.entries.len() >= THROTTLE_MAX_ENTRIES {
            self.make_room(now);
        }
        let entry = self.entries.entry(ip).or_insert(Failures {
            window_start: now,
            count: 0,
            blocked_until: None,
        });
        let blocked = entry.blocked_until.is_some_and(|until| now < until);
        if !blocked && now.duration_since(entry.window_start) >= THROTTLE_WINDOW {
            *entry = Failures {
                window_start: now,
                count: 0,
                blocked_until: None,
            };
        }
        entry.count = entry.count.saturating_add(1);
        if entry.count >= THROTTLE_MAX_FAILURES && !blocked {
            entry.blocked_until = Some(now + THROTTLE_BLOCK);
        }
    }

    /// Number of addresses tracked.
    #[must_use]
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Whether nothing is tracked.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Drops expired entries; if the map is still full, the one with the oldest window.
    fn make_room(&mut self, now: Instant) {
        self.entries.retain(|_, f| {
            now.duration_since(f.window_start) < THROTTLE_WINDOW
                || f.blocked_until.is_some_and(|until| now < until)
        });
        if self.entries.len() >= THROTTLE_MAX_ENTRIES
            && let Some(oldest) = self
                .entries
                .iter()
                .min_by_key(|(_, f)| f.window_start)
                .map(|(ip, _)| *ip)
        {
            self.entries.remove(&oldest);
        }
    }
}

/// 48 random alphanumeric characters.
#[must_use]
pub fn new_session_id() -> String {
    Alphanumeric.sample_string(&mut rand::rng(), SESSION_ID_LEN)
}

#[cfg(test)]
mod tests {
    use std::net::Ipv4Addr;

    use super::*;

    fn basic(user: &str, pass: &str) -> String {
        format!("Basic {}", STANDARD.encode(format!("{user}:{pass}")))
    }

    #[test]
    fn basic_header_parsing() {
        assert_eq!(
            parse_basic(&basic("alice", "pa:ss")),
            Some((b"alice".to_vec(), b"pa:ss".to_vec()))
        );
        assert_eq!(parse_basic(&basic("", "")), Some((Vec::new(), Vec::new())));
        let lower = format!("basic {}", STANDARD.encode("a:b"));
        assert_eq!(parse_basic(&lower), Some((b"a".to_vec(), b"b".to_vec())));
        assert_eq!(parse_basic("Bearer abc"), None);
        assert_eq!(parse_basic("Basic"), None);
        assert_eq!(parse_basic("Basic !!!not-base64"), None);
        // No colon in the decoded value.
        assert_eq!(
            parse_basic(&format!("Basic {}", STANDARD.encode("nocolon"))),
            None
        );
    }

    #[test]
    fn constant_time_compare_is_correct() {
        assert!(ct_eq(b"", b""));
        assert!(ct_eq(b"secret", b"secret"));
        assert!(!ct_eq(b"secret", b"secreT"));
        assert!(!ct_eq(b"secret", b"secre"));
        assert!(!ct_eq(b"secre", b"secret"));
        assert!(!ct_eq(b"", b"x"));
        assert!(!ct_eq(b"a\0", b"a"));
    }

    #[test]
    fn credentials_verify() {
        let c = Credentials::new("alice", "s3cret");
        assert!(c.verify(Some(&basic("alice", "s3cret"))));
        assert!(!c.verify(Some(&basic("alice", "wrong"))));
        assert!(!c.verify(Some(&basic("bob", "s3cret"))));
        assert!(!c.verify(Some("Basic")));
        assert!(!c.verify(None));
        // Empty credentials never accept a missing or malformed header.
        let empty = Credentials::new("", "");
        assert!(!empty.verify(None));
        assert!(!empty.verify(Some("garbage")));
        assert!(empty.verify(Some(&basic("", ""))));
    }

    #[test]
    fn host_guard() {
        let none: &[String] = &[];
        for ok in [
            "localhost",
            "LOCALHOST:9091",
            "127.0.0.1",
            "127.0.0.1:9091",
            "192.168.1.5:9091",
            "[::1]:9091",
            "[::1]",
            "::1",
        ] {
            assert!(host_allowed(Some(ok), none), "{ok}");
        }
        for bad in [
            "evil.example",
            "evil.example:9091",
            "localhost.evil.example",
            "",
        ] {
            assert!(!host_allowed(Some(bad), none), "{bad}");
        }
        let white = vec!["nas.lan".to_owned()];
        assert!(host_allowed(Some("NAS.lan:9091"), &white));
        assert!(!host_allowed(Some("other.lan"), &white));
        assert!(host_allowed(None, none));
    }

    #[test]
    fn throttle_blocks_after_ten_failures_for_a_minute() {
        let ip = IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1));
        let other = IpAddr::V4(Ipv4Addr::new(10, 0, 0, 2));
        let t0 = Instant::now();
        let mut th = Throttle::default();
        for i in 0..9 {
            th.record_failure(ip, t0 + Duration::from_secs(i));
        }
        assert!(!th.is_blocked(ip, t0 + Duration::from_secs(9)));
        th.record_failure(ip, t0 + Duration::from_secs(9));
        assert!(th.is_blocked(ip, t0 + Duration::from_secs(10)));
        assert!(th.is_blocked(ip, t0 + Duration::from_secs(68)));
        assert!(!th.is_blocked(ip, t0 + Duration::from_secs(69)));
        assert!(!th.is_blocked(other, t0 + Duration::from_secs(10)));
        // After the block the count starts over.
        for i in 0..9 {
            th.record_failure(ip, t0 + Duration::from_secs(100 + i));
        }
        assert!(!th.is_blocked(ip, t0 + Duration::from_secs(110)));
    }

    #[test]
    fn throttle_window_expires_slow_failures() {
        let ip = IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1));
        let t0 = Instant::now();
        let mut th = Throttle::default();
        for i in 0..30 {
            // One failure every 10 s: never 10 within a minute.
            th.record_failure(ip, t0 + Duration::from_secs(i * 10));
            assert!(!th.is_blocked(ip, t0 + Duration::from_secs(i * 10)));
        }
    }

    #[test]
    fn throttle_is_bounded() {
        let t0 = Instant::now();
        let mut th = Throttle::default();
        for n in 0..(THROTTLE_MAX_ENTRIES as u32 + 500) {
            let ip = IpAddr::V4(Ipv4Addr::from(n));
            th.record_failure(ip, t0 + Duration::from_millis(u64::from(n)));
            assert!(th.len() <= THROTTLE_MAX_ENTRIES);
        }
        assert_eq!(th.len(), THROTTLE_MAX_ENTRIES);
        // Expired entries make room first.
        th.record_failure(
            IpAddr::V4(Ipv4Addr::new(1, 2, 3, 4)),
            t0 + Duration::from_secs(600),
        );
        assert_eq!(th.len(), 1);
    }

    #[test]
    fn session_ids_are_48_alphanumerics_and_differ() {
        let a = new_session_id();
        assert_eq!(a.len(), 48);
        assert!(a.bytes().all(|b| b.is_ascii_alphanumeric()));
        assert_ne!(a, new_session_id());
    }
}
