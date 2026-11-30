use std::array;
use std::future::poll_fn;
use std::mem;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::task::Poll;

use bytes::Bytes;
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore, broadcast, mpsc};

use super::{
    Class, Config, Datagram, Receiver, SEND_FEEDBACK_CAPACITY, SendFeedback, TrySendError,
};

pub(super) const SEND_BATCH: usize = 16;
const UTP_SEND_BATCH: usize = 4;

#[derive(Debug)]
pub(super) struct Received {
    pub(super) datagram: Datagram,
    _bytes: OwnedSemaphorePermit,
}

pub(super) type ReceiveQueue = mpsc::Receiver<Received>;

#[derive(Debug)]
pub(super) struct Inbound {
    queue: mpsc::Sender<Received>,
    bytes: Arc<Semaphore>,
    pub(super) feedback: broadcast::Sender<SendFeedback>,
}

impl Inbound {
    pub(super) fn new(config: &Config) -> (Self, Receiver) {
        let (queue, receiver) = mpsc::channel(config.queue_datagrams_per_class);
        let (feedback, events) = broadcast::channel(SEND_FEEDBACK_CAPACITY);
        let channel = Self {
            queue,
            bytes: Arc::new(Semaphore::new(config.receive_queue_bytes)),
            feedback,
        };
        (channel, Receiver(receiver, events))
    }

    pub(super) fn try_send(&self, size: usize, datagram: impl FnOnce() -> Datagram) -> bool {
        let Ok(slot) = self.queue.try_reserve() else {
            return false;
        };
        let Ok(bytes) = self.bytes.clone().try_acquire_many_owned(byte_charge(size)) else {
            return false;
        };
        slot.send(Received {
            datagram: datagram(),
            _bytes: bytes,
        });
        true
    }
}

#[derive(Debug)]
pub(super) struct SendPacket {
    pub(super) dest: SocketAddr,
    pub(super) payload: Bytes,
    charge: SendCharge,
}

#[derive(Debug)]
struct SendBudget {
    reserved: [usize; 3],
    shared: usize,
}

#[derive(Debug)]
struct SendCapacity {
    budget: Mutex<SendBudget>,
    changed: [Notify; 3],
    max_per_class: usize,
}

impl SendCapacity {
    fn release(&self, class: Class, bytes: SendBytes) {
        if bytes.reserved == 0 && bytes.shared == 0 {
            return;
        }
        {
            let mut budget = self.budget.lock().expect("send budget poisoned");
            budget.reserved[class.index()] += bytes.reserved;
            budget.shared += bytes.shared;
        }
        if bytes.shared > 0 {
            for changed in &self.changed {
                changed.notify_waiters();
            }
        } else {
            self.changed[class.index()].notify_waiters();
        }
    }
}

#[derive(Debug, Default)]
struct SendBytes {
    reserved: usize,
    shared: usize,
}

#[derive(Debug)]
struct SendCharge {
    capacity: Arc<SendCapacity>,
    class: Class,
    bytes: SendBytes,
}

impl Drop for SendCharge {
    fn drop(&mut self) {
        self.capacity
            .release(self.class, mem::take(&mut self.bytes));
    }
}

#[derive(Clone, Debug)]
pub(super) struct Outbound {
    classes: [mpsc::Sender<SendPacket>; 3],
    capacity: Arc<SendCapacity>,
}

impl Outbound {
    pub(super) fn new(config: &Config) -> (Self, SendQueues) {
        let [(utp, utp_rx), (dht, dht_rx), (tracker, tracker_rx)] =
            array::from_fn(|_| mpsc::channel(config.queue_datagrams_per_class));
        let shared = config.send_queue_bytes - config.send_reserved_bytes * Class::ALL.len();
        let capacity = Arc::new(SendCapacity {
            budget: Mutex::new(SendBudget {
                reserved: [config.send_reserved_bytes; 3],
                shared,
            }),
            changed: array::from_fn(|_| Notify::new()),
            max_per_class: config.send_reserved_bytes + shared,
        });
        (
            Self {
                classes: [utp, dht, tracker],
                capacity: capacity.clone(),
            },
            SendQueues {
                classes: [utp_rx, dht_rx, tracker_rx],
                capacity,
                next: 0,
            },
        )
    }

    pub(super) fn try_send(
        &self,
        class: Class,
        dest: SocketAddr,
        payload: Bytes,
    ) -> Result<(), TrySendError> {
        let index = class.index();
        let channel = &self.classes[index];
        let (slot, charge) = {
            // Make admission and both byte charges atomic with respect to
            // other producers. A failed attempt never holds temporary credit.
            let mut budget = self.capacity.budget.lock().expect("send budget poisoned");
            let size = payload.len().max(1);
            let reserved = budget.reserved[index].min(size);
            let shared = size - reserved;
            if shared > budget.shared {
                return Err(if channel.is_closed() {
                    TrySendError::Closed(payload)
                } else {
                    TrySendError::Full(payload)
                });
            }
            let slot = match channel.try_reserve() {
                Ok(slot) => slot,
                Err(mpsc::error::TrySendError::Full(())) => {
                    return Err(TrySendError::Full(payload));
                }
                Err(mpsc::error::TrySendError::Closed(())) => {
                    return Err(TrySendError::Closed(payload));
                }
            };
            budget.reserved[index] -= reserved;
            budget.shared -= shared;
            let charge = SendCharge {
                capacity: self.capacity.clone(),
                class,
                bytes: SendBytes { reserved, shared },
            };
            (slot, charge)
        };
        slot.send(SendPacket {
            dest,
            payload,
            charge,
        });
        Ok(())
    }

    pub(super) async fn send(
        &self,
        class: Class,
        dest: SocketAddr,
        mut payload: Bytes,
    ) -> Result<(), TrySendError> {
        if payload.len().max(1) > self.capacity.max_per_class {
            return Err(TrySendError::TooLarge(payload));
        }
        let index = class.index();
        let channel = &self.classes[index];
        loop {
            // notify_waiters covers changes even before this future is polled.
            let changed = self.capacity.changed[index].notified();
            payload = match self.try_send(class, dest, payload) {
                Err(TrySendError::Full(payload)) => payload,
                result => return result,
            };
            tokio::select! {
                () = changed => {},
                () = channel.closed() => return Err(TrySendError::Closed(payload)),
            }
            tokio::task::consume_budget().await;
        }
    }
}

fn byte_charge(size: usize) -> u32 {
    // Both socket paths limit a datagram to at most 64 KiB.
    size.max(1) as u32
}

#[derive(Debug)]
pub(super) struct SendQueues {
    classes: [mpsc::Receiver<SendPacket>; 3],
    capacity: Arc<SendCapacity>,
    next: usize,
}

impl SendQueues {
    pub(super) async fn next_batch(&mut self, batch: &mut Vec<SendPacket>) -> Class {
        poll_fn(|cx| {
            for offset in 0..Class::ALL.len() {
                let index = (self.next + offset) % Class::ALL.len();
                let class = Class::ALL[index];
                let limit = if class == Class::Utp {
                    UTP_SEND_BATCH
                } else {
                    SEND_BATCH
                };
                if let Poll::Ready(1..) = self.classes[index].poll_recv_many(cx, batch, limit) {
                    self.next = (index + 1) % Class::ALL.len();
                    // Channel slots are free before the socket releases bytes.
                    self.capacity.changed[index].notify_waiters();
                    return Poll::Ready(class);
                }
            }
            Poll::Pending
        })
        .await
    }

    pub(super) fn release_prefix(&self, class: Class, batch: &mut Vec<SendPacket>, count: usize) {
        // Combine completed charges into one refund. The remaining packets
        // still return their own bytes if the socket task is cancelled.
        let mut released = SendBytes::default();
        for mut packet in batch.drain(..count) {
            debug_assert_eq!(packet.charge.class, class);
            let bytes = mem::take(&mut packet.charge.bytes);
            released.reserved += bytes.reserved;
            released.shared += bytes.shared;
        }
        self.capacity.release(class, released);
    }
}
