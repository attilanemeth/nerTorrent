//! Caller-clocked, IP-bound announce tokens.

use std::{
    fmt,
    net::IpAddr,
    time::{Duration, Instant},
};

use sha2::{Digest, Sha256};

use crate::NodeId;

/// Age of one token secret generation.
pub const ROTATION_INTERVAL: Duration = Duration::from_secs(5 * 60);

/// Opaque token sent in a get_peers response.
pub type Token = [u8; 16];

/// Issues tokens using the current secret and accepts the immediately previous generation.
pub struct TokenManager {
    root: [u8; 32],
    started_at: Instant,
    generation: u64,
    current: [u8; 32],
    previous: Option<[u8; 32]>,
}

impl fmt::Debug for TokenManager {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TokenManager")
            .field("generation", &self.generation)
            .finish_non_exhaustive()
    }
}

impl TokenManager {
    /// Initializes the manager from 32 caller-supplied cryptographically random bytes.
    pub fn new(secret: [u8; 32], now: Instant) -> Self {
        Self {
            root: secret,
            started_at: now,
            generation: 0,
            current: derive(&secret, b"token", 0),
            previous: None,
        }
    }

    /// Advances the secret generation to the caller's time, including after skipped ticks.
    pub fn rotate(&mut self, now: Instant) {
        let generation =
            now.saturating_duration_since(self.started_at).as_secs() / ROTATION_INTERVAL.as_secs();
        if generation <= self.generation {
            return;
        }
        self.previous = Some(if generation == self.generation + 1 {
            self.current
        } else {
            derive(&self.root, b"token", generation - 1)
        });
        self.current = derive(&self.root, b"token", generation);
        self.generation = generation;
    }

    /// Issues an opaque token for this IP address using the current secret.
    pub fn issue(&self, ip: IpAddr) -> Token {
        hash(ip, &self.current, None)
    }

    /// Checks the token against the current and previous secrets for this IP address.
    pub fn verify(&self, ip: IpAddr, token: &[u8]) -> bool {
        self.verify_for(ip, token, None)
    }

    pub(crate) fn issue_item(&self, ip: IpAddr, target: NodeId) -> Token {
        hash(ip, &self.current, Some(target))
    }

    pub(crate) fn verify_item(&self, ip: IpAddr, target: NodeId, token: &[u8]) -> bool {
        self.verify_for(ip, token, Some(target))
    }

    fn verify_for(&self, ip: IpAddr, token: &[u8], target: Option<NodeId>) -> bool {
        let Ok(token) = <&Token>::try_from(token) else {
            return false;
        };
        let current_matches = same(token, &hash(ip, &self.current, target));
        let previous_matches = self
            .previous
            .as_ref()
            .is_some_and(|secret| same(token, &hash(ip, secret, target)));
        current_matches | previous_matches
    }

    pub(crate) fn derive(&self, purpose: &[u8], counter: u64) -> [u8; 32] {
        derive(&self.root, purpose, counter)
    }
}

fn derive(root: &[u8; 32], purpose: &[u8], counter: u64) -> [u8; 32] {
    let mut hash = Sha256::new();
    hash.update(purpose);
    hash.update(counter.to_be_bytes());
    hash.update(root);
    hash.finalize().into()
}

fn hash(ip: IpAddr, secret: &[u8; 32], target: Option<NodeId>) -> Token {
    let mut hash = Sha256::new();
    match ip.to_canonical() {
        IpAddr::V4(ip) => hash.update(ip.octets()),
        IpAddr::V6(ip) => hash.update(ip.octets()),
    }
    if let Some(target) = target {
        hash.update(target.0);
    }
    hash.update(secret);
    let mut result = [0; 16];
    result.copy_from_slice(&hash.finalize()[..16]);
    result
}

fn same(a: &Token, b: &Token) -> bool {
    a.iter()
        .zip(b)
        .fold(0, |difference, (a, b)| difference | (a ^ b))
        == 0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tokens_bind_the_ip_and_expire_after_two_generations() {
        let start = Instant::now();
        let mut tokens = TokenManager::new([71; 32], start);
        let ip = IpAddr::from([1, 2, 3, 4]);
        let first = tokens.issue(ip);
        assert!(tokens.verify(ip, &first));
        assert!(!tokens.verify(IpAddr::from([1, 2, 3, 5]), &first));
        assert!(!tokens.verify(ip, &first[..15]));
        tokens.rotate(start + ROTATION_INTERVAL);
        let second = tokens.issue(ip);
        assert_ne!(first, second);
        assert!(tokens.verify(ip, &first));
        tokens.rotate(start + 2 * ROTATION_INTERVAL);
        assert!(!tokens.verify(ip, &first));
        assert!(tokens.verify(ip, &second));
        tokens.rotate(start + 20 * ROTATION_INTERVAL);
        assert!(!tokens.verify(ip, &second));
    }
}
