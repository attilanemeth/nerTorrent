//! Session-wide admission of peer connections: the connection budget (descriptors), the cap on
//! inbound handshakes in flight and the per-IP limit on half-open ones.
//!
//! A handshake slot is held from `accept` until the peer is handed to its torrent's mailbox.
//! When all slots are taken the *oldest* handshake in flight is evicted for the new one, so a
//! flood of idle sockets cannot keep honest peers out for longer than it takes the flood to
//! be replaced (an honest handshake finishes in milliseconds, long before it is the oldest).

use std::collections::{BTreeMap, HashMap};
use std::net::{IpAddr, SocketAddr};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use tokio::sync::{OwnedSemaphorePermit, Semaphore, oneshot};

/// One connection of the session's budget: held by a socket from `accept` (or the connect
/// call) until the peer is gone.
pub(crate) type ConnPermit = OwnedSemaphorePermit;

#[derive(Debug)]
pub(crate) struct Admission {
    conns: Arc<Semaphore>,
    queue_waiters: Arc<Semaphore>,
    max_inflight: usize,
    max_per_ip: usize,
    inner: Mutex<Inflight>,
    /// When a torrent below its fair share last found the connection budget spent.
    starved: Mutex<Option<Instant>>,
}

#[derive(Debug, Default)]
struct Inflight {
    next: u64,
    /// Oldest first.
    slots: BTreeMap<u64, Slot>,
    per_ip: HashMap<IpAddr, usize>,
}

#[derive(Debug)]
struct Slot {
    ip: Option<IpAddr>,
    evict: oneshot::Sender<()>,
}

/// An inbound handshake in flight. Dropping it frees the slot.
#[derive(Debug)]
pub(crate) struct HandshakeSlot {
    adm: Arc<Admission>,
    id: u64,
    /// Resolves when this handshake was evicted to make room for a newer one.
    pub(crate) evicted: oneshot::Receiver<()>,
}

impl Admission {
    pub(crate) fn new(max_connections: usize, max_inflight: usize, max_per_ip: usize) -> Arc<Self> {
        Arc::new(Self {
            conns: Arc::new(Semaphore::new(max_connections)),
            // Keep most connection permits available for active torrents.
            queue_waiters: Arc::new(Semaphore::new((max_connections / 4).clamp(1, 16))),
            max_inflight: max_inflight.max(1),
            max_per_ip: max_per_ip.max(1),
            inner: Mutex::new(Inflight::default()),
            starved: Mutex::new(None),
        })
    }

    /// Takes one connection from the session's budget, `None` when it is spent.
    pub(crate) fn try_conn(&self) -> Option<ConnPermit> {
        Arc::clone(&self.conns).try_acquire_owned().ok()
    }

    /// Reserves room to hold an admitted connection while its torrent is queued.
    pub(crate) fn try_queue_waiter(&self) -> Option<OwnedSemaphorePermit> {
        Arc::clone(&self.queue_waiters).try_acquire_owned().ok()
    }

    /// A torrent below its fair share could not get a connection: the budget is spent.
    pub(crate) fn report_starved(&self, now: Instant) {
        *self.starved.lock().unwrap_or_else(PoisonError::into_inner) = Some(now);
    }

    /// Whether some torrent reported starvation within `window`.
    pub(crate) fn starving(&self, now: Instant, window: Duration) -> bool {
        self.starved
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_some_and(|t| now.saturating_duration_since(t) < window)
    }

    /// Connections still available.
    #[cfg(test)]
    pub(crate) fn conns_available(&self) -> usize {
        self.conns.available_permits()
    }

    /// Opens a handshake slot for a connection from `addr`. `None` if that IP already has
    /// `max_per_ip` handshakes in flight (loopback is exempt: local peers share an address).
    /// A full table evicts its oldest slot.
    pub(crate) fn begin_handshake(self: &Arc<Self>, addr: SocketAddr) -> Option<HandshakeSlot> {
        let ip = addr.ip().to_canonical();
        let ip = (!ip.is_loopback()).then(|| crate::addr::host_key(ip));
        let mut g = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(ip) = ip
            && g.per_ip.get(&ip).copied().unwrap_or(0) >= self.max_per_ip
        {
            return None;
        }
        while g.slots.len() >= self.max_inflight {
            let Some((_, old)) = g.slots.pop_first() else {
                break;
            };
            g.release_ip(old.ip);
            let _ = old.evict.send(());
        }
        let id = g.next;
        g.next += 1;
        let (tx, rx) = oneshot::channel();
        g.slots.insert(id, Slot { ip, evict: tx });
        if let Some(ip) = ip {
            *g.per_ip.entry(ip).or_default() += 1;
        }
        Some(HandshakeSlot {
            adm: Arc::clone(self),
            id,
            evicted: rx,
        })
    }

    /// Handshakes in flight.
    #[cfg(test)]
    pub(crate) fn inflight(&self) -> usize {
        self.inner
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .slots
            .len()
    }
}

impl Inflight {
    fn release_ip(&mut self, ip: Option<IpAddr>) {
        if let Some(ip) = ip
            && let Some(n) = self.per_ip.get_mut(&ip)
        {
            *n -= 1;
            if *n == 0 {
                self.per_ip.remove(&ip);
            }
        }
    }
}

impl Drop for HandshakeSlot {
    fn drop(&mut self) {
        let mut g = self
            .adm
            .inner
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if let Some(slot) = g.slots.remove(&self.id) {
            g.release_ip(slot.ip);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn addr(ip: [u8; 4], port: u16) -> SocketAddr {
        SocketAddr::from((ip, port))
    }

    #[tokio::test]
    async fn oldest_handshake_is_evicted_when_full() {
        let adm = Admission::new(10, 2, 8);
        let mut a = adm.begin_handshake(addr([127, 0, 0, 1], 1)).unwrap();
        let b = adm.begin_handshake(addr([127, 0, 0, 1], 2)).unwrap();
        assert!(a.evicted.try_recv().is_err());
        let c = adm.begin_handshake(addr([127, 0, 0, 1], 3)).unwrap();
        assert!((&mut a.evicted).await.is_ok(), "oldest was told to go");
        assert_eq!(adm.inflight(), 2);
        drop((b, c));
        assert_eq!(adm.inflight(), 0);
    }

    #[test]
    fn per_ip_limit_skips_loopback() {
        let adm = Admission::new(10, 100, 2);
        let ip = [203, 0, 113, 9];
        let a = adm.begin_handshake(addr(ip, 1)).unwrap();
        let _b = adm.begin_handshake(addr(ip, 2)).unwrap();
        assert!(adm.begin_handshake(addr(ip, 3)).is_none());
        assert!(adm.begin_handshake(addr([203, 0, 113, 10], 3)).is_some());
        drop(a);
        assert!(adm.begin_handshake(addr(ip, 4)).is_some());
        let lo: Vec<_> = (1..20)
            .map(|p| adm.begin_handshake(addr([127, 0, 0, 1], p)).unwrap())
            .collect();
        assert_eq!(lo.len(), 19);
    }

    #[test]
    fn connection_budget() {
        let adm = Admission::new(2, 4, 4);
        let a = adm.try_conn().unwrap();
        let _b = adm.try_conn().unwrap();
        assert!(adm.try_conn().is_none());
        drop(a);
        assert_eq!(adm.conns_available(), 1);
    }

    #[test]
    fn queue_waiters_have_a_smaller_session_budget() {
        let adm = Admission::new(8, 4, 4);
        let first = adm.try_queue_waiter().unwrap();
        let _second = adm.try_queue_waiter().unwrap();
        assert!(adm.try_queue_waiter().is_none());
        drop(first);
        assert!(adm.try_queue_waiter().is_some());
    }
}
