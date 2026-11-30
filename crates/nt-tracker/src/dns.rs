use std::{
    io,
    net::{SocketAddr, ToSocketAddrs},
    sync::Arc,
};

use tokio::sync::Semaphore;

use crate::policy::is_public_ip;

const MAX_RESOLVED_ADDRESSES: usize = 32;

#[derive(Debug, thiserror::Error)]
#[error("no permitted tracker address in this address family")]
pub(super) struct NoAddressForFamily;

#[derive(Clone, Debug)]
pub(super) struct Resolver {
    slots: Arc<Semaphore>,
}

impl Resolver {
    pub(super) fn new(max_lookups: usize) -> Self {
        Self {
            slots: Arc::new(Semaphore::new(max_lookups.min(Semaphore::MAX_PERMITS))),
        }
    }

    pub(super) async fn lookup(&self, host: String, port: u16) -> io::Result<Vec<SocketAddr>> {
        self.run(move || {
            Ok((host.as_str(), port)
                .to_socket_addrs()?
                .take(MAX_RESOLVED_ADDRESSES)
                .collect())
        })
        .await
    }

    async fn run<T: Send + 'static>(
        &self,
        resolve: impl FnOnce() -> io::Result<T> + Send + 'static,
    ) -> io::Result<T> {
        let slot = self.slots.clone().try_acquire_owned().map_err(|_| {
            io::Error::new(io::ErrorKind::WouldBlock, "tracker DNS budget exhausted")
        })?;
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
