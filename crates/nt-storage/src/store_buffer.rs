use std::sync::Arc;

use tokio::sync::{OwnedSemaphorePermit, Semaphore, TryAcquireError};

/// A byte budget shared by all torrents. When it is exhausted, peer tasks stop reading
/// their sockets, so TCP flow control throttles senders while the disk catches up.
#[derive(Clone, Debug)]
pub struct StoreBuffer {
    sem: Arc<Semaphore>,
    capacity: u32,
}

/// Reserved bytes in a [`StoreBuffer`]; released on drop (attach it to the disk write job).
#[derive(Debug)]
pub struct Permit {
    _permit: Option<OwnedSemaphorePermit>,
    bytes: u32,
}

impl Permit {
    /// Number of bytes held.
    #[must_use]
    pub const fn bytes(&self) -> usize {
        self.bytes as usize
    }

    /// An empty permit that holds nothing.
    #[must_use]
    pub const fn empty() -> Self {
        Self {
            _permit: None,
            bytes: 0,
        }
    }

    /// Moves up to `n` bytes of this permit into a new permit (fewer if this one holds
    /// less). Dropping the pieces releases the bytes independently.
    #[must_use]
    pub fn split(&mut self, n: usize) -> Self {
        let n = u32::try_from(n).unwrap_or(u32::MAX).min(self.bytes);
        if n == 0 {
            return Self::empty();
        }
        let Some(inner) = self._permit.as_mut() else {
            return Self::empty();
        };
        match inner.split(n as usize) {
            Some(part) => {
                self.bytes -= n;
                Self {
                    _permit: Some(part),
                    bytes: n,
                }
            }
            None => Self::empty(),
        }
    }

    /// Absorbs `other`, so one drop releases both. Permits from different buffers cannot be
    /// merged; `other` is then simply released.
    pub fn merge(&mut self, mut other: Self) {
        let Some(theirs) = other._permit.take() else {
            return;
        };
        match self._permit.as_mut() {
            Some(mine) if Arc::ptr_eq(mine.semaphore(), theirs.semaphore()) => {
                mine.merge(theirs);
                self.bytes = self.bytes.saturating_add(other.bytes);
            }
            Some(_) => {}
            None => {
                self._permit = Some(theirs);
                self.bytes = other.bytes;
            }
        }
    }
}

/// Default budget: 32 MiB (see DECISIONS.md: RSS tracks this value, throughput does not).
pub const DEFAULT_STORE_BUFFER_BYTES: usize = 32 * 1024 * 1024;

impl Default for StoreBuffer {
    fn default() -> Self {
        Self::new(DEFAULT_STORE_BUFFER_BYTES)
    }
}

impl StoreBuffer {
    /// Budget of `capacity` bytes (clamped to `u32::MAX`).
    #[must_use]
    pub fn new(capacity: usize) -> Self {
        let capacity = u32::try_from(capacity).unwrap_or(u32::MAX);
        Self {
            sem: Arc::new(Semaphore::new(capacity as usize)),
            capacity,
        }
    }

    /// Total budget.
    #[must_use]
    pub const fn capacity(&self) -> usize {
        self.capacity as usize
    }

    /// Bytes currently free.
    #[must_use]
    pub fn available(&self) -> usize {
        self.sem.available_permits()
    }

    /// Bytes currently unavailable, including permits granted to waiting reservations.
    #[must_use]
    pub fn reserved_bytes(&self) -> usize {
        self.capacity().saturating_sub(self.available())
    }

    /// Non-blocking reservation; `None` if not enough budget is free right now.
    /// Requests larger than the whole capacity are clamped to it.
    #[must_use]
    pub fn try_reserve(&self, bytes: usize) -> Option<Permit> {
        let n = self.clamp(bytes);
        match Arc::clone(&self.sem).try_acquire_many_owned(n) {
            Ok(p) => Some(Permit {
                _permit: Some(p),
                bytes: n,
            }),
            Err(TryAcquireError::NoPermits | TryAcquireError::Closed) => None,
        }
    }

    /// Waits (FIFO-fair) until `bytes` are free. Requests larger than the capacity are
    /// clamped to it so they cannot wait forever.
    pub async fn reserve(&self, bytes: usize) -> Permit {
        let n = self.clamp(bytes);
        // The semaphore is never closed; if it somehow were, hand out an empty permit.
        let permit = Arc::clone(&self.sem).acquire_many_owned(n).await.ok();
        Permit {
            bytes: if permit.is_some() { n } else { 0 },
            _permit: permit,
        }
    }

    fn clamp(&self, bytes: usize) -> u32 {
        u32::try_from(bytes).unwrap_or(u32::MAX).min(self.capacity)
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    #[test]
    fn try_reserve_and_release() {
        let sb = StoreBuffer::new(100);
        let a = sb.try_reserve(60).unwrap();
        assert_eq!(a.bytes(), 60);
        assert!(sb.try_reserve(60).is_none());
        let b = sb.try_reserve(40).unwrap();
        assert_eq!(sb.reserved_bytes(), a.bytes() + b.bytes());
        drop(a);
        assert_eq!(sb.reserved_bytes(), b.bytes());
        drop(b);
        assert_eq!(sb.reserved_bytes(), 0);
        // Oversized request is clamped.
        assert_eq!(sb.try_reserve(1000).unwrap().bytes(), 100);
    }

    #[test]
    fn split_and_merge() {
        let sb = StoreBuffer::new(100);
        let mut a = sb.try_reserve(60).unwrap();
        let b = a.split(25);
        assert_eq!((a.bytes(), b.bytes()), (35, 25));
        assert_eq!(sb.reserved_bytes(), a.bytes() + b.bytes());
        drop(a);
        assert_eq!(sb.available(), 75);
        let mut e = Permit::empty();
        e.merge(b);
        assert_eq!(e.bytes(), 25);
        let c = sb.try_reserve(10).unwrap();
        e.merge(c);
        assert_eq!(e.bytes(), 35);
        // Over-splitting yields what is there.
        let all = e.split(1000);
        assert_eq!((all.bytes(), e.bytes()), (35, 0));
        assert_eq!(sb.available(), 65);
        drop(all);
        assert_eq!(sb.available(), 100);
    }

    #[tokio::test]
    async fn reserve_waits_for_release() {
        let sb = StoreBuffer::new(100);
        let a = sb.try_reserve(100).unwrap();
        let sb2 = sb.clone();
        let waiter = tokio::spawn(async move { sb2.reserve(50).await.bytes() });
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!waiter.is_finished(), "must block while the buffer is full");
        drop(a);
        assert_eq!(waiter.await.unwrap(), 50);
        assert_eq!(sb.available(), 100);
    }
}
