use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::{Arc, Weak};

use tokio::sync::{mpsc, oneshot};

type Key = (SocketAddr, u32);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RegisterTrackerError {
    AlreadyRegistered,
    TooManyTransactions,
    Busy,
    Closed,
    WrongAddressFamily,
}

/// A live tracker registration. Dropping it immediately invalidates the route.
#[derive(Debug)]
#[must_use]
pub struct TrackerTransaction {
    _alive: Arc<()>,
}

#[derive(Debug)]
pub(super) struct Registration {
    key: Key,
    alive: Weak<()>,
    reply: oneshot::Sender<Result<(), RegisterTrackerError>>,
}

impl Registration {
    pub(super) async fn register(
        registrations: &mpsc::Sender<Self>,
        source: SocketAddr,
        id: u32,
    ) -> Result<TrackerTransaction, RegisterTrackerError> {
        let alive = Arc::new(());
        let (reply, result) = oneshot::channel();
        let request = Self {
            key: (source, id),
            alive: Arc::downgrade(&alive),
            reply,
        };
        registrations.try_send(request).map_err(|err| match err {
            mpsc::error::TrySendError::Full(_) => RegisterTrackerError::Busy,
            mpsc::error::TrySendError::Closed(_) => RegisterTrackerError::Closed,
        })?;
        result.await.map_err(|_| RegisterTrackerError::Closed)??;
        Ok(TrackerTransaction { _alive: alive })
    }
}

#[derive(Debug)]
pub(super) struct TrackerTransactions {
    entries: HashMap<Key, Weak<()>>,
    capacity: usize,
}

impl TrackerTransactions {
    pub(super) fn new(capacity: usize) -> Self {
        Self {
            entries: HashMap::new(),
            capacity,
        }
    }

    pub(super) fn contains(&self, source: SocketAddr, id: u32) -> bool {
        self.entries
            .get(&(source, id))
            .is_some_and(|alive| alive.strong_count() != 0)
    }

    pub(super) fn register(&mut self, request: Registration) {
        if request.reply.is_closed() {
            return;
        }
        let (source, id) = request.key;
        if self.contains(source, id) {
            let _ = request
                .reply
                .send(Err(RegisterTrackerError::AlreadyRegistered));
            return;
        }
        if self.entries.len() == self.capacity {
            self.entries.retain(|_, alive| alive.strong_count() != 0);
            if self.entries.len() == self.capacity {
                let _ = request
                    .reply
                    .send(Err(RegisterTrackerError::TooManyTransactions));
                return;
            }
        }
        self.entries.insert(request.key, request.alive);
        let _ = request.reply.send(Ok(()));
    }
}
