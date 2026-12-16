//! One FIFO owner at a time for the ordered operations on a torrent.

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, Weak};

use tokio::sync::{Semaphore, mpsc, oneshot};

use super::TorrentKey;

const MAX_JOBS: usize = 32;
type Job = Pin<Box<dyn Future<Output = ()> + Send>>;
type Sender = mpsc::Sender<Job>;

pub(super) struct Lanes {
    senders: Mutex<HashMap<TorrentKey, Weak<Sender>>>,
    jobs: Arc<Semaphore>,
}

impl Default for Lanes {
    fn default() -> Self {
        Self {
            senders: Mutex::default(),
            jobs: Arc::new(Semaphore::new(MAX_JOBS)),
        }
    }
}

impl Lanes {
    /// Runs stream work (reader opens and seeks) in the torrent's lane. Admission is
    /// bounded across every lane; a full lane rejects the work.
    pub async fn run<T: Send + 'static>(
        self: &Arc<Self>,
        key: TorrentKey,
        work: impl Future<Output = T> + Send + 'static,
    ) -> Option<T> {
        let jobs = Arc::clone(&self.jobs);
        let permit = jobs.acquire_owned().await.ok()?;
        self.enqueue(key, work, Some(permit), false).await
    }

    /// Runs a user control command (Pause, Remove) in the torrent's lane. It skips
    /// the stream admission limit and waits for lane capacity instead of failing,
    /// so a busy stream can delay a Pause briefly but never reject it.
    pub async fn run_control<T: Send + 'static>(
        self: &Arc<Self>,
        key: TorrentKey,
        work: impl Future<Output = T> + Send + 'static,
    ) -> Option<T> {
        self.enqueue(key, work, None, true).await
    }

    async fn enqueue<T: Send + 'static>(
        &self,
        key: TorrentKey,
        work: impl Future<Output = T> + Send + 'static,
        permit: Option<tokio::sync::OwnedSemaphorePermit>,
        wait: bool,
    ) -> Option<T> {
        let sender = {
            let mut senders = crate::lock(&self.senders);
            senders.retain(|_, sender| sender.strong_count() > 0);
            let slot = senders.entry(key).or_default();
            if let Some(sender) = slot.upgrade() {
                sender
            } else {
                let (sender, mut receiver) = mpsc::channel::<Job>(MAX_JOBS);
                let sender = Arc::new(sender);
                *slot = Arc::downgrade(&sender);
                tokio::spawn(async move {
                    while let Some(work) = receiver.recv().await {
                        work.await;
                    }
                });
                sender
            }
        };
        let (reply, result) = oneshot::channel();
        let owner = Arc::clone(&sender);
        // Keep the lane discoverable until queued work finishes, including when a
        // disconnected HTTP client drops the response future. The global permit
        // bounds admitted work across every lane and lives as long as that work.
        let job: Job = Box::pin(async move {
            let _owner = owner;
            let _permit = permit;
            let _ = reply.send(work.await);
        });
        if wait {
            sender.send(job).await.ok()?;
        } else {
            sender.try_send(job).ok()?;
        }
        result.await.ok()
    }
}
