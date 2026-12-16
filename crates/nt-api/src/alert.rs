//! Notifications about engine events.
//!
//! The engine keeps alerts in a bounded queue; read them with `nt_engine::Engine::drain_alerts`
//! or `nt_engine::Engine::pop_alert`. When the queue is full the oldest alert is dropped and
//! counted in [`SessionSnapshot::alerts_dropped`](crate::snapshot::SessionSnapshot::alerts_dropped).
//! Alerts are hints; the snapshot is the source of truth for the current state.

use std::collections::VecDeque;

use serde::{Deserialize, Serialize};

use crate::TorrentId;
use crate::command::CommandErrorCode;
use crate::snapshot::{ContentRisk, TorrentState};

/// Default capacity of the engine's alert queue.
pub const DEFAULT_ALERT_CAPACITY: usize = 2_000;

/// A fixed-size notification. Detailed errors can be carried by snapshot rows or
/// command results.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Alert {
    /// A torrent's [`TorrentState`] changed (also sent once for each new torrent).
    TorrentStateChanged {
        /// The torrent.
        id: TorrentId,
        /// Its new state.
        state: TorrentState,
    },
    /// A torrent became finished: every wanted piece is verified and flushed to disk.
    ///
    /// Sent when this engine run first sees it finished, so a torrent that was already
    /// complete is reported again shortly after each engine start, and again after a recheck
    /// or after un-skipping files completes. To notify the user only once, compare with the
    /// state you showed before.
    TorrentFinished {
        /// The torrent.
        id: TorrentId,
    },
    /// Metadata for a torrent added in this engine run triggered a content warning.
    /// Sent once per add, including when a magnet resolves. Restored torrents are silent.
    SuspiciousContent {
        /// The torrent.
        id: TorrentId,
        /// Highest risk among the torrent's flagged files.
        risk: ContentRisk,
    },
    /// A torrent was removed by [`Command::Remove`](crate::command::Command::Remove).
    TorrentRemoved {
        /// The removed torrent.
        id: TorrentId,
    },
    /// A torrent hit an error. For a torrent that is still listed, the message is in
    /// [`TorrentRow::error`](crate::snapshot::TorrentRow::error); for a removed torrent it
    /// means the removal (or the file deletion) did not finish cleanly.
    TorrentError {
        /// The torrent.
        id: TorrentId,
        /// The kind of failure.
        code: CommandErrorCode,
    },
    /// Network interface unavailable. The engine is waiting for the configured binding.
    NetworkInterfaceUnavailable,
    /// A session-wide failure, such as the torrent list not being saved.
    SessionError {
        /// The kind of failure.
        code: CommandErrorCode,
    },
}

/// Single-owner FIFO for UI notifications. The capacity also bounds retained alert
/// payload bytes because alerts own no heap allocations.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "AlertQueueData")]
pub struct AlertQueue {
    capacity: usize,
    dropped: u64,
    alerts: VecDeque<Alert>,
}

impl Default for AlertQueue {
    fn default() -> Self {
        Self::with_capacity(DEFAULT_ALERT_CAPACITY)
    }
}

impl AlertQueue {
    /// Creates an empty queue. A capacity of zero drops every alert.
    #[must_use]
    pub fn with_capacity(capacity: usize) -> Self {
        Self {
            capacity,
            dropped: 0,
            alerts: VecDeque::new(),
        }
    }

    /// Number of queued alerts.
    #[must_use]
    pub fn len(&self) -> usize {
        self.alerts.len()
    }

    /// Bytes of live alerts in the queue.
    ///
    /// Computed as `len * size_of::<Alert>()`, which is exact only while `Alert` owns no heap
    /// data (asserted at compile time below). If a variant ever gains a `String` or `Vec`,
    /// this must sum the heap parts too.
    #[must_use]
    pub fn queued_bytes(&self) -> usize {
        const _: () = assert!(!std::mem::needs_drop::<Alert>());
        self.len() * size_of::<Alert>()
    }

    /// Whether the queue holds no alerts.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.alerts.is_empty()
    }

    /// Lifetime count, saturating at `u64::MAX`. Popping alerts leaves it intact.
    #[must_use]
    pub fn dropped(&self) -> u64 {
        self.dropped
    }

    /// Enqueues an alert and returns true. At capacity the incoming alert is dropped
    /// and this method returns false, preserving the FIFO order of retained alerts.
    pub fn push(&mut self, alert: Alert) -> bool {
        if self.alerts.len() == self.capacity {
            self.dropped = self.dropped.saturating_add(1);
            return false;
        }
        self.alerts.push_back(alert);
        true
    }

    /// Takes the oldest alert.
    pub fn pop(&mut self) -> Option<Alert> {
        self.alerts.pop_front()
    }
}

#[derive(Deserialize)]
struct AlertQueueData {
    capacity: usize,
    dropped: u64,
    alerts: VecDeque<Alert>,
}

impl TryFrom<AlertQueueData> for AlertQueue {
    type Error = &'static str;

    fn try_from(data: AlertQueueData) -> Result<Self, Self::Error> {
        if data.alerts.len() > data.capacity {
            return Err("alert queue exceeds its capacity");
        }
        Ok(Self {
            capacity: data.capacity,
            dropped: data.dropped,
            alerts: data.alerts,
        })
    }
}
