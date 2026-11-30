use std::collections::HashMap;
use std::time::Duration;

use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use hyper::HeaderMap;
use hyper::header::{COOKIE, HeaderValue};
use rand::{TryRng, rngs::SysRng};
use tokio::time::Instant;

const CAPACITY: usize = 64;
const COOKIE_NAME: &str = "nt_session";

struct Session {
    order: u64,
    last_used: Instant,
}

pub(crate) struct Sessions {
    entries: HashMap<String, Session>,
    idle: Duration,
    next_order: u64,
}

impl Sessions {
    pub(crate) fn new(idle: Duration) -> Self {
        Self {
            entries: HashMap::new(),
            idle,
            next_order: 0,
        }
    }

    pub(crate) fn start(
        &mut self,
        previous: Option<&str>,
        now: Instant,
    ) -> Result<String, rand::rngs::SysError> {
        let id = loop {
            let mut bytes = [0; 32];
            SysRng.try_fill_bytes(&mut bytes)?;
            let id = URL_SAFE_NO_PAD.encode(bytes);
            if !self.entries.contains_key(&id) {
                break id;
            }
        };
        if let Some(previous) = previous {
            self.remove(previous);
        }
        self.entries
            .retain(|_, session| now.duration_since(session.last_used) < self.idle);
        if self.entries.len() == CAPACITY
            && let Some(oldest) = self.entries.iter().min_by_key(|(_, session)| session.order)
        {
            let id = oldest.0.clone();
            self.remove(&id);
        }
        self.entries.insert(
            id.clone(),
            Session {
                order: self.next_order,
                last_used: now,
            },
        );
        self.next_order = self.next_order.wrapping_add(1);
        Ok(id)
    }

    pub(crate) fn refresh(&mut self, id: &str, now: Instant) -> bool {
        let Some(session) = self.entries.get_mut(id) else {
            return false;
        };
        if now.duration_since(session.last_used) >= self.idle {
            self.remove(id);
            return false;
        }
        session.last_used = now;
        true
    }

    pub(crate) fn is_active(&self, id: &str, now: Instant) -> bool {
        self.entries
            .get(id)
            .is_some_and(|session| now.duration_since(session.last_used) < self.idle)
    }

    pub(crate) fn remove(&mut self, id: &str) {
        self.entries.remove(id);
    }
}

pub(crate) fn session_cookie(headers: &HeaderMap) -> Option<&str> {
    headers
        .get_all(COOKIE)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(';'))
        .filter_map(|pair| pair.trim().split_once('='))
        .find_map(|(name, id)| (name == COOKIE_NAME).then_some(id))
}

pub(crate) fn set_session_cookie(id: &str, secure: bool, clear: bool) -> HeaderValue {
    let max_age = if clear { "; Max-Age=0" } else { "" };
    let secure = if secure { "; Secure" } else { "" };
    let cookie = format!("{COOKIE_NAME}={id}; HttpOnly; SameSite=Strict; Path=/{max_age}{secure}");
    // The token is generated from base64url (or empty for logout) and the attributes are literals.
    let mut header =
        HeaderValue::from_str(&cookie).expect("server-generated cookie is a valid header value");
    header.set_sensitive(true);
    header
}

#[cfg(test)]
mod tests {
    use hyper::header::HeaderValue;

    use super::*;

    fn cookie(headers: &HeaderMap) -> Option<&str> {
        session_cookie(headers)
    }

    #[test]
    fn cookie_parsing_is_tolerant_and_never_panics() {
        let mut h = HeaderMap::new();
        assert_eq!(cookie(&h), None);
        for (value, want) in [
            ("nt_session=abc", Some("abc")),
            ("a=1;nt_session=abc;b=2", Some("abc")),
            ("  a=1 ;   nt_session=abc  ; b=2", Some("abc")),
            ("nt_session=first; nt_session=second", Some("first")),
            ("xnt_session=abc", None),
            ("nt_session", None),
            ("nt_session=", Some("")),
            (";;;=;==", None),
            ("", None),
        ] {
            h.insert(COOKIE, HeaderValue::from_str(value).unwrap());
            assert_eq!(cookie(&h), want, "{value:?}");
        }
        h.insert(
            COOKIE,
            HeaderValue::from_bytes(b"nt_session=\xff\xfe").unwrap(),
        );
        assert_eq!(cookie(&h), None);
        h.insert(COOKIE, HeaderValue::from_static("a=1"));
        h.append(COOKIE, HeaderValue::from_static("nt_session=second-header"));
        assert_eq!(cookie(&h), Some("second-header"));
    }
}
