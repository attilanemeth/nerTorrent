use nt_net::binding::Binding;

use std::{
    collections::HashMap,
    fmt, io,
    net::{IpAddr, SocketAddr, ToSocketAddrs},
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::Duration,
};

use tokio::{
    sync::{Semaphore, watch},
    time::Instant,
};

use crate::policy::is_public_ip;

const MAX_RESOLVED_ADDRESSES: usize = 32;
/// How long a successful, non-empty answer is reused.
const POSITIVE_TTL: Duration = Duration::from_secs(60);
/// How long a failed or empty answer is reused.
const NEGATIVE_TTL: Duration = Duration::from_secs(10);
/// Maximum number of host names kept in the cache.
const CACHE_CAPACITY: usize = 256;

#[derive(Debug, thiserror::Error)]
#[error("no permitted tracker address in this address family")]
pub(super) struct NoAddressForFamily;

/// Blocking name lookup; returns the raw, unfiltered address list of a host.
type LookupFn = Arc<dyn Fn(&str) -> io::Result<Vec<IpAddr>> + Send + Sync>;

/// A cloneable lookup outcome (`io::Error` is not `Clone`).
type Outcome = Result<Arc<[IpAddr]>, (io::ErrorKind, String)>;

/// Resolves tracker host names with a small TTL cache and one in-flight
/// lookup per host. Clones share all state.
#[derive(Clone, Debug)]
pub(super) struct Resolver {
    inner: Arc<Inner>,
}

struct Inner {
    slots: Arc<Semaphore>,
    lookup: LookupFn,
    binding: Option<Binding>,
    state: Mutex<State>,
}

impl fmt::Debug for Inner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Inner").finish_non_exhaustive()
    }
}

#[derive(Default)]
struct State {
    cache: HashMap<String, CacheEntry>,
    inflight: HashMap<String, watch::Receiver<Option<Outcome>>>,
}

struct CacheEntry {
    outcome: Outcome,
    inserted: Instant,
    expires: Instant,
}

impl State {
    fn cached(&self, host: &str, now: Instant) -> Option<Outcome> {
        self.cache
            .get(host)
            .filter(|entry| entry.expires > now)
            .map(|entry| entry.outcome.clone())
    }

    fn insert(&mut self, host: String, outcome: Outcome, now: Instant) {
        let ttl = match &outcome {
            Ok(ips) if !ips.is_empty() => POSITIVE_TTL,
            _ => NEGATIVE_TTL,
        };
        if !self.cache.contains_key(&host) && self.cache.len() >= CACHE_CAPACITY {
            self.cache.retain(|_, entry| entry.expires > now);
            if self.cache.len() >= CACHE_CAPACITY
                && let Some(oldest) = self
                    .cache
                    .iter()
                    .min_by_key(|(_, entry)| entry.inserted)
                    .map(|(host, _)| host.clone())
            {
                self.cache.remove(&oldest);
            }
        }
        self.cache.insert(
            host,
            CacheEntry {
                outcome,
                inserted: now,
                expires: now + ttl,
            },
        );
    }
}

/// Removes the in-flight marker of a leader, also when its future is dropped.
/// Waiters then see the closed channel and retry. Only the leader's own marker
/// is removed: once it is gone, a new leader may have registered its own.
struct InflightGuard<'a> {
    inner: &'a Inner,
    host: &'a str,
    marker: watch::Receiver<Option<Outcome>>,
    armed: bool,
}

impl InflightGuard<'_> {
    /// Removes the marker under an already held lock and disarms the guard.
    fn remove_in(&mut self, state: &mut State) {
        if self.armed {
            self.armed = false;
            remove_own_marker(state, self.host, &self.marker);
        }
    }
}

impl Drop for InflightGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            remove_own_marker(&mut self.inner.lock(), self.host, &self.marker);
        }
    }
}

fn remove_own_marker(state: &mut State, host: &str, marker: &watch::Receiver<Option<Outcome>>) {
    if state
        .inflight
        .get(host)
        .is_some_and(|rx| rx.same_channel(marker))
    {
        state.inflight.remove(host);
    }
}

impl Inner {
    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

fn system_lookup(host: &str) -> io::Result<Vec<IpAddr>> {
    Ok((host, 0)
        .to_socket_addrs()?
        .map(|addr| addr.ip())
        .take(MAX_RESOLVED_ADDRESSES)
        .collect())
}

enum Role {
    Hit(Outcome),
    Wait(watch::Receiver<Option<Outcome>>),
    Lead(watch::Sender<Option<Outcome>>),
}

impl Resolver {
    pub(super) fn new(max_lookups: usize) -> Self {
        Self::with_binding(max_lookups, None)
    }

    #[cfg(test)]
    pub(super) fn with_lookup(max_lookups: usize, lookup: LookupFn) -> Self {
        Self::build(max_lookups, lookup, None)
    }

    pub(super) fn with_binding(max_lookups: usize, binding: Option<Binding>) -> Self {
        Self::build(max_lookups, Arc::new(system_lookup), binding)
    }

    pub(super) fn binding(&self) -> Option<&Binding> {
        self.inner.binding.as_ref()
    }

    fn build(max_lookups: usize, lookup: LookupFn, binding: Option<Binding>) -> Self {
        Self {
            inner: Arc::new(Inner {
                slots: Arc::new(Semaphore::new(max_lookups.min(Semaphore::MAX_PERMITS))),
                lookup,
                binding,
                state: Mutex::new(State::default()),
            }),
        }
    }

    pub(super) async fn lookup(&self, host: String, port: u16) -> io::Result<Vec<SocketAddr>> {
        let outcome = loop {
            // The lock is only held for map access, never across an await.
            let role = {
                let mut state = self.inner.lock();
                if let Some(outcome) = state.cached(&host, Instant::now()) {
                    Role::Hit(outcome)
                } else if let Some(rx) = state.inflight.get(&host) {
                    Role::Wait(rx.clone())
                } else {
                    let (tx, rx) = watch::channel(None);
                    state.inflight.insert(host.clone(), rx);
                    Role::Lead(tx)
                }
            };
            match role {
                Role::Hit(outcome) => break outcome,
                Role::Wait(mut rx) => {
                    // A closed channel means the leader was cancelled: retry.
                    if let Ok(done) = rx.wait_for(Option::is_some).await
                        && let Some(outcome) = done.clone()
                    {
                        break outcome;
                    }
                }
                Role::Lead(tx) => break self.lead(&host, tx).await,
            }
        };
        match outcome {
            Ok(ips) => Ok(ips.iter().map(|ip| SocketAddr::new(*ip, port)).collect()),
            Err((kind, message)) => Err(io::Error::new(kind, message)),
        }
    }

    async fn lead(&self, host: &str, tx: watch::Sender<Option<Outcome>>) -> Outcome {
        let mut guard = InflightGuard {
            inner: &self.inner,
            host,
            marker: tx.subscribe(),
            armed: true,
        };
        let lookup = self.inner.lookup.clone();
        let name = host.to_owned();
        let result = match self.binding() {
            Some(binding) => match self.try_slot() {
                Ok(_slot) => binding.lookup(&name).await,
                Err(error) => Err(error),
            },
            None => self.run(move || lookup(&name)).await,
        };
        let outcome: Outcome = match result {
            Ok(mut ips) => {
                ips.truncate(MAX_RESOLVED_ADDRESSES);
                Ok(ips.into())
            }
            Err(error) => Err((error.kind(), error.to_string())),
        };
        // A spent DNS budget is local back-pressure, not a property of the host.
        let cacheable = !matches!(&outcome, Err((io::ErrorKind::WouldBlock, _)));
        {
            let mut state = self.inner.lock();
            if cacheable {
                state.insert(host.to_owned(), outcome.clone(), Instant::now());
            }
            guard.remove_in(&mut state);
        }
        tx.send_replace(Some(outcome.clone()));
        outcome
    }

    fn try_slot(&self) -> io::Result<tokio::sync::OwnedSemaphorePermit> {
        self.inner
            .slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| io::Error::new(io::ErrorKind::WouldBlock, "tracker DNS budget exhausted"))
    }

    async fn run<T: Send + 'static>(
        &self,
        resolve: impl FnOnce() -> io::Result<T> + Send + 'static,
    ) -> io::Result<T> {
        let slot = self.try_slot()?;
        // Cancelling the waiting request cannot cancel getaddrinfo. Charge the
        // slot until the blocking worker actually exits.
        tokio::task::spawn_blocking(move || {
            let _slot = slot;
            resolve()
        })
        .await
        .map_err(io::Error::other)?
    }
}

pub(super) struct HttpResolver {
    pub(super) resolver: Resolver,
    pub(super) public_only: bool,
    /// `Some(true)` keeps only IPv6 answers, `Some(false)` only IPv4 ones, `None` both.
    pub(super) ipv6: Option<bool>,
}

impl reqwest::dns::Resolve for HttpResolver {
    fn resolve(&self, name: reqwest::dns::Name) -> reqwest::dns::Resolving {
        let resolver = self.resolver.clone();
        let public_only = self.public_only;
        let ipv6 = self.ipv6;
        Box::pin(async move {
            let mut addresses = resolver.lookup(name.as_str().to_owned(), 0).await?;
            if public_only {
                addresses.retain(|addr| is_public_ip(addr.ip()));
            }
            if addresses.is_empty() {
                return Err(io::Error::other("no permitted tracker address").into());
            }
            if let Some(v6) = ipv6 {
                addresses.retain(|addr| addr.is_ipv6() == v6);
                if addresses.is_empty() {
                    return Err(NoAddressForFamily.into());
                }
            }
            Ok(Box::new(addresses.into_iter()) as reqwest::dns::Addrs)
        })
    }
}

#[cfg(test)]
mod tests {
    use reqwest::dns::Resolve as _;

    use super::*;

    use std::sync::atomic::{AtomicUsize, Ordering};

    fn counting(
        f: impl Fn(&str, usize) -> io::Result<Vec<IpAddr>> + Send + Sync + 'static,
    ) -> (Resolver, Arc<AtomicUsize>) {
        let calls = Arc::new(AtomicUsize::new(0));
        let counter = calls.clone();
        let resolver = Resolver::with_lookup(
            64,
            Arc::new(move |host| {
                let n = counter.fetch_add(1, Ordering::SeqCst) + 1;
                std::thread::sleep(Duration::from_millis(2));
                f(host, n)
            }),
        );
        (resolver, calls)
    }

    fn ok_ip(_: &str, _: usize) -> io::Result<Vec<IpAddr>> {
        Ok(vec![IpAddr::from([192, 0, 2, 1])])
    }

    fn fail(_: &str, _: usize) -> io::Result<Vec<IpAddr>> {
        Err(io::Error::new(io::ErrorKind::NotFound, "nxdomain"))
    }

    #[tokio::test(start_paused = true)]
    async fn concurrent_lookups_of_one_host_share_one_call() {
        let (resolver, calls) = counting(ok_ip);
        let tasks: Vec<_> = (0..20)
            .map(|_| {
                let resolver = resolver.clone();
                tokio::spawn(async move { resolver.lookup("tracker.test".into(), 6969).await })
            })
            .collect();
        for task in tasks {
            let addrs = task.await.unwrap().unwrap();
            assert_eq!(addrs, vec![SocketAddr::from(([192, 0, 2, 1], 6969))]);
        }
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn positive_entry_lives_sixty_seconds() {
        let (resolver, calls) = counting(ok_ip);
        resolver.lookup("a.test".into(), 1).await.unwrap();
        tokio::time::advance(Duration::from_secs(59)).await;
        let addrs = resolver.lookup("a.test".into(), 2).await.unwrap();
        assert_eq!(addrs[0].port(), 2, "port is applied per caller");
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        tokio::time::advance(Duration::from_secs(2)).await;
        resolver.lookup("a.test".into(), 1).await.unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn negative_entry_lives_ten_seconds() {
        let (resolver, calls) = counting(|_, n| {
            if n == 1 {
                Err(io::Error::new(io::ErrorKind::NotFound, "nxdomain"))
            } else {
                ok_ip("", n)
            }
        });
        let error = resolver.lookup("a.test".into(), 1).await.unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::NotFound);
        tokio::time::advance(Duration::from_secs(9)).await;
        assert!(resolver.lookup("a.test".into(), 1).await.is_err());
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        tokio::time::advance(Duration::from_secs(2)).await;
        assert!(resolver.lookup("a.test".into(), 1).await.is_ok());
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn empty_answer_is_cached_like_an_error() {
        let (resolver, calls) = counting(|_, _| Ok(Vec::new()));
        assert!(
            resolver
                .lookup("a.test".into(), 1)
                .await
                .unwrap()
                .is_empty()
        );
        assert!(
            resolver
                .lookup("a.test".into(), 1)
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        tokio::time::advance(Duration::from_secs(11)).await;
        resolver.lookup("a.test".into(), 1).await.unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn cache_is_bounded() {
        let (resolver, calls) = counting(ok_ip);
        for i in 0..CACHE_CAPACITY + 10 {
            resolver.lookup(format!("h{i}.test"), 1).await.unwrap();
            tokio::time::advance(Duration::from_millis(1)).await;
        }
        assert_eq!(resolver.inner.lock().cache.len(), CACHE_CAPACITY);
        // The oldest entry was evicted, the newest is still cached.
        let before = calls.load(Ordering::SeqCst);
        resolver
            .lookup(format!("h{}.test", CACHE_CAPACITY + 9), 1)
            .await
            .unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), before);
        resolver.lookup("h0.test".into(), 1).await.unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), before + 1);
    }

    #[tokio::test(start_paused = true)]
    async fn different_hosts_do_not_coalesce() {
        let (resolver, calls) = counting(ok_ip);
        let (a, b) = tokio::join!(
            resolver.lookup("a.test".into(), 1),
            resolver.lookup("b.test".into(), 1)
        );
        a.unwrap();
        b.unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn in_flight_error_reaches_every_waiter() {
        let (resolver, calls) = counting(fail);
        let tasks: Vec<_> = (0..8)
            .map(|_| {
                let resolver = resolver.clone();
                tokio::spawn(async move { resolver.lookup("a.test".into(), 1).await })
            })
            .collect();
        for task in tasks {
            let error = task.await.unwrap().unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::NotFound);
        }
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        // And the failure is cached.
        assert!(resolver.lookup("a.test".into(), 1).await.is_err());
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn old_leader_guard_keeps_a_newer_leaders_marker() {
        let (resolver, _calls) = counting(ok_ip);
        let inner = &resolver.inner;
        let (old_tx, old_rx) = watch::channel(None);
        inner.lock().inflight.insert("a.test".into(), old_rx);
        let mut guard = InflightGuard {
            inner,
            host: "a.test",
            marker: old_tx.subscribe(),
            armed: true,
        };
        // The old leader finishes and removes its own marker...
        guard.remove_in(&mut inner.lock());
        assert!(inner.lock().inflight.is_empty());
        // ...a new leader registers before the old guard is dropped...
        let (new_tx, new_rx) = watch::channel(None);
        inner.lock().inflight.insert("a.test".into(), new_rx);
        drop(guard);
        // ...and keeps its marker.
        assert!(
            inner.lock().inflight["a.test"].same_channel(&new_tx.subscribe()),
            "the old guard removed the new leader's marker"
        );
        // A cancelled leader's guard still removes its own marker.
        let (tx, rx) = watch::channel(None);
        inner.lock().inflight.insert("b.test".into(), rx);
        drop(InflightGuard {
            inner,
            host: "b.test",
            marker: tx.subscribe(),
            armed: true,
        });
        assert!(!inner.lock().inflight.contains_key("b.test"));
    }

    #[tokio::test(start_paused = true)]
    async fn cancelled_leader_lets_a_waiter_take_over() {
        let (resolver, calls) = counting(ok_ip);
        let leader = tokio::spawn({
            let resolver = resolver.clone();
            async move { resolver.lookup("a.test".into(), 1).await }
        });
        tokio::task::yield_now().await;
        let waiter = tokio::spawn({
            let resolver = resolver.clone();
            async move { resolver.lookup("a.test".into(), 1).await }
        });
        tokio::task::yield_now().await;
        leader.abort();
        assert!(waiter.await.unwrap().is_ok());
        assert!(calls.load(Ordering::SeqCst) >= 1);
    }

    #[tokio::test]
    async fn http_connector_resolver_filters_local_addresses() {
        let resolver = Resolver::new(1);
        let public = HttpResolver {
            resolver: resolver.clone(),
            public_only: true,
            ipv6: None,
        };
        let local_allowed = HttpResolver {
            resolver,
            public_only: false,
            ipv6: None,
        };
        assert!(public.resolve("localhost".parse().unwrap()).await.is_err());
        let mut addresses = local_allowed
            .resolve("localhost".parse().unwrap())
            .await
            .unwrap()
            .peekable();
        assert!(addresses.peek().is_some());
        assert!(addresses.all(|address| address.ip().is_loopback()));
    }

    #[tokio::test]
    async fn http_connector_resolver_keeps_one_family() {
        let v4_only = HttpResolver {
            resolver: Resolver::new(1),
            public_only: false,
            ipv6: Some(false),
        };
        let mut addresses = v4_only
            .resolve("127.0.0.1".parse().unwrap())
            .await
            .unwrap()
            .peekable();
        assert!(addresses.peek().is_some());
        assert!(addresses.all(|address| address.is_ipv4()));
        let v6_only = HttpResolver {
            resolver: Resolver::new(1),
            public_only: false,
            ipv6: Some(true),
        };
        assert!(v6_only.resolve("127.0.0.1".parse().unwrap()).await.is_err());
    }

    #[tokio::test]
    async fn dns_budget_remains_charged_when_a_waiter_is_cancelled() {
        let resolver = Resolver::new(1);
        let (release, wait) = std::sync::mpsc::channel();
        let (started, ready) = tokio::sync::oneshot::channel();
        let task = tokio::spawn({
            let resolver = resolver.clone();
            async move {
                resolver
                    .run(move || {
                        started.send(()).unwrap();
                        let _ = wait.recv();
                        Ok(())
                    })
                    .await
            }
        });
        ready.await.unwrap();
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        let result = resolver.run(|| Ok(())).await;
        assert_eq!(result.unwrap_err().kind(), io::ErrorKind::WouldBlock);
        release.send(()).unwrap();
    }
}
