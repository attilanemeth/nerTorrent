//! File selection in the torrent actor: file priorities, `Finished` and BEP 53 `so=`.
//!
//! Priorities are kept per layout file (`Actor::file_prio`) and turned into piece priorities
//! with [`select::piece_priorities`]: a piece takes the highest priority of the real files it
//! overlaps. A change runs in two phases so that storage and picker never disagree: first the
//! storage side ([`Selection::apply`]: divert newly skipped files that are absent, merge
//! newly wanted ones; blocking, on the blocking pool), then, back on the actor, the picker
//! (`Picker::set_priorities`), the per-peer interest counts, and the completion state.
//! Requests queue behind a running change; the initial check waits for them, because a check
//! that read a skipped file before it was diverted would only find it missing anyway, but
//! one that ran after a merge must see the real file.
//!
//! State semantics (libtorrent's): when every wanted piece is verified (and the wanted files
//! pass `VerifyLengths`) the torrent is [`TorrentState::Seeding`] if it has every piece, and
//! [`TorrentState::Finished`] otherwise. Wanting a skipped file again moves `Finished` back to
//! `Downloading`; skipping the rest of what is missing moves `Downloading` to `Finished`.

use std::collections::VecDeque;
use std::io;
use std::ops::RangeInclusive;
use std::sync::Arc;

use nt_core::{Bitfield, PieceIndex};
use nt_picker::Priority;
use tokio::sync::oneshot;
use tracing::{info, warn};

use super::{Actor, IoEvent};
use crate::select::{self, Selection};
use crate::session::FilePriorityError;
use crate::stats::TorrentState;

/// What a caller asks to change, by metainfo file index.
#[derive(Debug)]
pub(crate) enum Change {
    All(Vec<Priority>),
    One(usize, Priority),
}

pub(crate) type Reply = oneshot::Sender<Result<(), FilePriorityError>>;

/// A priority change waiting for its storage phase. `prios` is per layout file. Requests that
/// queue behind a running change coalesce into one job: every request builds its target on
/// the previous one, so the last target is the whole truth and all callers share the result.
#[derive(Debug)]
pub(crate) struct SelectJob {
    pub(crate) prios: Vec<Priority>,
    pub(crate) replies: Vec<Reply>,
}

/// Callers that may wait on queued changes at once; past it a request is refused as busy
/// (a move can hold the selection back for a long time).
pub(crate) const MAX_PENDING_REPLIES: usize = 64;

/// Selection state of the actor.
#[derive(Debug, Default)]
pub(crate) struct SelectState {
    pub(crate) selection: Option<Arc<Selection>>,
    /// The storage phase of a change is running.
    pub(crate) busy: bool,
    /// The target of the running storage phase: not applied yet, so a request that arrives
    /// meanwhile has to build on it.
    pub(crate) inflight: Option<Vec<Priority>>,
    /// At most one job: queued requests coalesce.
    pub(crate) queue: VecDeque<SelectJob>,
    /// Bumped whenever the selection is about to change or has changed; a result computed
    /// under an older value (`VerifyLengths`) may describe a different wanted set.
    pub(crate) generation: u64,
    /// `so=` of a magnet link, applied when the metadata arrives.
    pub(crate) so: Vec<RangeInclusive<u32>>,
}

/// The priorities BEP 53 `so=` asks for: files in `ranges` stay `Normal`, all others are
/// skipped. A selection that names no file of the torrent selects everything.
pub(crate) fn select_only(files: usize, ranges: &[RangeInclusive<u32>]) -> Option<Vec<Priority>> {
    let hit = |i: usize| u32::try_from(i).is_ok_and(|i| ranges.iter().any(|r| r.contains(&i)));
    if !(0..files).any(hit) {
        return None;
    }
    Some(
        (0..files)
            .map(|i| {
                if hit(i) {
                    Priority::Normal
                } else {
                    Priority::Skip
                }
            })
            .collect(),
    )
}

impl SelectState {
    /// The newest requested priorities: the queued job's, else the running one's, else the
    /// applied ones.
    fn latest<'a>(&'a self, applied: &'a [Priority]) -> &'a [Priority] {
        self.queue
            .back()
            .map(|j| &j.prios)
            .or(self.inflight.as_ref())
            .map_or(applied, Vec::as_slice)
    }

    /// Queues `prios` (built on [`latest`](Self::latest)): it replaces the waiting job's
    /// target and joins its callers, so the queue never holds more than one vector.
    fn push(&mut self, prios: Vec<Priority>, reply: Option<Reply>) {
        if let Some(back) = self.queue.back_mut() {
            back.prios = prios;
            back.replies.extend(reply);
        } else {
            self.queue.push_back(SelectJob {
                prios,
                replies: reply.into_iter().collect(),
            });
        }
    }

    fn pending_replies(&self) -> usize {
        self.queue.iter().map(|j| j.replies.len()).sum()
    }
}

impl Actor {
    /// The initial check has passed its start-up (queue slot, resume record). Files are
    /// prepared by `pump_check` itself, after the selection is resolved.
    fn check_scanning(&self) -> bool {
        !self.check_deferred && !self.resume_pending
    }

    /// The layout's files, all `Normal`: the state before any priority is set.
    pub(super) fn init_file_prio(&mut self) {
        self.file_prio = vec![Priority::Normal; self.ctx.storage.layout().files().len()];
        self.skip_mask = Bitfield::new(self.ctx.num_pieces);
    }

    /// Queues the magnet link's `so=` selection (BEP 53) now that the file list is known.
    pub(super) fn apply_select_only(&mut self) {
        let ranges = std::mem::take(&mut self.select.so);
        let Some(meta) = self.meta.as_ref() else {
            return;
        };
        let Some(by_meta) = select_only(meta.files.len(), &ranges) else {
            return;
        };
        let layout = self.ctx.storage.layout();
        let mut prios = vec![Priority::Normal; layout.files().len()];
        for (m, l) in select::meta_to_layout(meta, layout).into_iter().enumerate() {
            prios[l] = by_meta[m];
        }
        info!(
            wanted = by_meta.iter().filter(|&&p| p != Priority::Skip).count(),
            files = by_meta.len(),
            "magnet link selects files (so=)"
        );
        self.queue_select(prios, None);
    }

    /// A caller's request (metainfo indices).
    pub(super) fn on_select(&mut self, change: Change, reply: Reply) {
        let Some(meta) = self.meta.as_ref() else {
            let _ = reply.send(Err(FilePriorityError::NoMetadata));
            return;
        };
        if self.select.selection.is_none() || self.file_prio.is_empty() {
            let _ = reply.send(Err(FilePriorityError::NoMetadata));
            return;
        }
        let layout = self.ctx.storage.layout();
        let map = select::meta_to_layout(meta, layout);
        if self.select.pending_replies() >= MAX_PENDING_REPLIES {
            let _ = reply.send(Err(FilePriorityError::Busy));
            return;
        }
        // Changes stack: a single-file change builds on the latest request (queued, else the
        // running one), not on the applied priorities.
        let mut prios = self.select.latest(&self.file_prio).to_vec();
        match change {
            Change::All(list) => {
                if list.len() != map.len() {
                    let _ = reply.send(Err(FilePriorityError::BadLength {
                        expected: map.len(),
                    }));
                    return;
                }
                for (&l, p) in map.iter().zip(list) {
                    prios[l] = p;
                }
            }
            Change::One(i, p) => {
                let Some(&l) = map.get(i) else {
                    let _ = reply.send(Err(FilePriorityError::BadIndex));
                    return;
                };
                prios[l] = p;
            }
        }
        self.queue_select(prios, Some(reply));
    }

    pub(super) fn queue_select(&mut self, prios: Vec<Priority>, reply: Option<Reply>) {
        self.select.push(prios, reply);
        self.pump_select();
    }

    /// True while a change is running or waiting: the initial check holds back.
    pub(super) fn selecting(&self) -> bool {
        self.select.busy || !self.select.queue.is_empty()
    }

    pub(super) fn pump_select(&mut self) {
        // While a storage move uses the files, the selection waits (it is applied after).
        if self.select.busy || self.move_io_busy() {
            return;
        }
        let Some(job) = self.select.queue.pop_front() else {
            return;
        };
        let Some(sel) = self.select.selection.clone() else {
            for r in job.replies {
                let _ = r.send(Err(FilePriorityError::NoMetadata));
            }
            return;
        };
        self.select.busy = true;
        self.select.inflight = Some(job.prios.clone());
        self.select.generation += 1;
        let skipped: Vec<bool> = job.prios.iter().map(|&p| p == Priority::Skip).collect();
        // The storage Arc keeps the output reservation alive for the blocking task.
        let guard = Arc::clone(&self.ctx.storage);
        let io = self.ctx.io.clone();
        tokio::task::spawn_blocking(move || {
            let result = sel.apply(&skipped);
            drop(guard);
            let _ = io.send(IoEvent::SelectionApplied {
                prios: job.prios,
                replies: job.replies,
                result,
            });
        });
    }

    pub(super) fn on_selection_applied(
        &mut self,
        prios: Vec<Priority>,
        replies: Vec<Reply>,
        result: io::Result<()>,
    ) {
        self.select.busy = false;
        self.select.inflight = None;
        self.select.generation += 1;
        match result {
            Ok(()) => {
                let changed = prios != self.file_prio;
                self.file_prio = prios;
                if changed {
                    if self.state == TorrentState::Checking
                        && self.preallocation == nt_storage::Preallocation::Full
                        && self.file_preparation == super::FilePreparation::Ready
                    {
                        self.file_preparation = super::FilePreparation::Needed;
                        self.lengths_ok = false;
                    }
                    self.apply_piece_priorities();
                    self.priorities_changed();
                }
                for r in replies {
                    let _ = r.send(Ok(()));
                }
            }
            Err(e) => {
                warn!(error = %e, "applying the file selection failed");
                for r in replies {
                    let _ = r.send(Err(FilePriorityError::Storage(e.to_string())));
                }
                self.fail(format!("cannot apply the file selection: {e}"));
            }
        }
        self.pump_select();
        // Only a check that is already scanning may continue: one that still waits for its
        // queue slot, its file preparation or its resume record starts itself when ready.
        if self.state == TorrentState::Checking && !self.selecting() && self.check_scanning() {
            self.pump_check();
        }
    }

    /// Pushes the file priorities down to the picker (also after the picker was replaced).
    pub(super) fn apply_piece_priorities(&mut self) {
        let n = self.ctx.num_pieces;
        if n == 0 || self.file_prio.is_empty() {
            return;
        }
        let pieces = select::piece_priorities(self.ctx.storage.layout(), &self.file_prio);
        let mut skip = Bitfield::new(n);
        for (i, &p) in pieces.iter().enumerate() {
            if p == Priority::Skip {
                skip.set(i as u32);
            }
        }
        self.picker.set_priorities(PieceIndex(0), &pieces);
        self.skip_mask = skip;
        let mut wanted = self.file_prio.iter().filter(|&&p| p != Priority::Skip);
        let first = wanted.next();
        self.prio_mixed = wanted.any(|p| Some(p) != first);
    }

    /// The resume record's priority bytes, one per layout file.
    pub(super) fn priority_bytes(&self) -> Vec<u8> {
        self.file_prio
            .iter()
            .map(|&p| select::priority_byte(p))
            .collect()
    }

    /// Priorities from a resume record replace the current ones (queued behind `so=`).
    pub(super) fn restore_priorities(&mut self, bytes: &[u8]) {
        if bytes.is_empty() || bytes.len() != self.file_prio.len() {
            return;
        }
        let prios: Vec<Priority> = bytes.iter().map(|&b| select::byte_priority(b)).collect();
        // The selection queue's last request (so=) is superseded by the record.
        self.select.queue.retain(|j| !j.replies.is_empty());
        if prios != self.file_prio {
            self.queue_select(prios, None);
        }
    }

    /// The selection changed: recount interest, wake peers, settle the completion state.
    fn priorities_changed(&mut self) {
        self.ckpt.dirty = true;
        if self.state != TorrentState::Checking {
            self.settle_completion();
            let keys: Vec<u32> = self.peers.keys().copied().collect();
            for k in keys {
                if let Some(p) = self.peers.get_mut(&k) {
                    p.need = if p.seed {
                        crate::interest::Need::all_wanted(self.picker.we_have(), &self.skip_mask)
                    } else {
                        crate::interest::Need::scan_wanted(
                            self.picker.we_have(),
                            &self.skip_mask,
                            &p.bitfield,
                        )
                    };
                }
                self.update_interest(k);
            }
            self.wake_idle_where(|q| q.need.any());
        }
        self.update_control();
        self.publish();
    }

    /// After a selection change outside the initial check: moves between `Downloading`,
    /// `Finished` and `Seeding` as the wanted set dictates.
    fn settle_completion(&mut self) {
        if self.meta.is_none() {
            return;
        }
        let complete = self.picker.is_complete();
        match self.state {
            TorrentState::Downloading if complete => self.on_complete(),
            TorrentState::Finished if !complete => {
                info!(name = %self.name(), "a skipped file is wanted again; downloading");
                self.set_state(TorrentState::Downloading);
                self.lengths_ok = false;
                self.durable = false;
                self.ckpt.seeding_since = None;
                self.connect_peers(super::maintenance::now());
            }
            TorrentState::Finished if self.have_all() => {
                self.set_state(TorrentState::Seeding);
            }
            _ => {}
        }
    }

    /// Every piece of the torrent is verified.
    pub(super) fn have_all(&self) -> bool {
        self.picker.we_have().count_ones() == self.ctx.num_pieces
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn queued_requests_coalesce_into_one_job_and_keep_every_caller() {
        let mut st = SelectState::default();
        let applied = vec![Priority::Normal; 3];
        let mut rxs = Vec::new();
        for i in 0..1000usize {
            let mut prios = st.latest(&applied).to_vec();
            prios[i % 3] = if i % 2 == 0 {
                Priority::Skip
            } else {
                Priority::High
            };
            let (tx, rx) = oneshot::channel();
            rxs.push(rx);
            st.push(prios, Some(tx));
            assert_eq!(st.queue.len(), 1);
        }
        assert_eq!(st.pending_replies(), 1000);
        // The last request saw every earlier one.
        let want = (0..1000usize).fold(applied.clone(), |mut p, i| {
            p[i % 3] = if i % 2 == 0 {
                Priority::Skip
            } else {
                Priority::High
            };
            p
        });
        assert_eq!(st.queue[0].prios, want);
    }

    #[test]
    fn a_request_builds_on_the_running_change() {
        let mut st = SelectState::default();
        let applied = vec![Priority::Normal; 2];
        st.inflight = Some(vec![Priority::Skip, Priority::Normal]);
        assert_eq!(st.latest(&applied), [Priority::Skip, Priority::Normal]);
        st.push(vec![Priority::Skip, Priority::High], None);
        assert_eq!(st.latest(&applied), [Priority::Skip, Priority::High]);
    }
}

#[cfg(test)]
mod generation_tests {
    #![allow(clippy::unwrap_used)]

    use std::path::PathBuf;
    use std::sync::mpsc;
    use std::time::{Duration, Instant};

    use nt_bencode::OwnedValue;
    use nt_metainfo::Metainfo;

    use crate::select::{VERIFY_HOLDS, VerifyHold};
    use crate::{FilePriority, Session, SessionConfig, TorrentState};

    const PIECE: usize = 16 * 1024;
    const NAME: &str = "generation-test";

    fn payload(len: usize, seed: u8) -> Vec<u8> {
        (0..len).map(|i| (i as u8).wrapping_mul(7) ^ seed).collect()
    }

    /// A length verdict computed under an older selection is discarded and the verdict is
    /// decided again: a stale failure must not stop a torrent that is fine for its
    /// current wanted set.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_stale_length_verdict_is_discarded_after_a_selection_change() {
        let files = [("a.bin", payload(40_000, 1)), ("b.bin", payload(50_000, 2))];
        let all: Vec<u8> = files.iter().flat_map(|(_, d)| d.clone()).collect();
        let pieces: Vec<u8> = all.chunks(PIECE).flat_map(|c| nt_hash::sha1(c).0).collect();
        let list: Vec<OwnedValue> = files
            .iter()
            .map(|(n, d)| {
                OwnedValue::dict()
                    .with("length", d.len() as i64)
                    .with("path", vec![OwnedValue::from(*n)])
            })
            .collect();
        let info = OwnedValue::dict()
            .with("files", list)
            .with("name", NAME)
            .with("piece length", PIECE as i64)
            .with("pieces", pieces);
        let torrent = OwnedValue::dict().with("info", info).to_bytes();
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(dir.path().join(NAME)).unwrap();
        for (n, d) in &files {
            std::fs::write(dir.path().join(NAME).join(n), d).unwrap();
        }

        let (entered_tx, entered_rx) = mpsc::channel();
        let (verdict_tx, verdict_rx) = mpsc::channel();
        VERIFY_HOLDS.lock().unwrap().push((
            PathBuf::from(NAME).join("a.bin"),
            VerifyHold {
                entered: entered_tx,
                verdict: verdict_rx,
            },
        ));
        let session = Session::new(SessionConfig {
            listen_addr: None,
            enable_trackers: false,
            enable_dht: false,
            enable_portmap: false,
            ..SessionConfig::default()
        })
        .await
        .unwrap();
        let h = session
            .add_torrent(Metainfo::from_bytes(&torrent).unwrap(), dir.path())
            .unwrap();
        // The first length check is held on a disk worker, its verdict still unknown.
        tokio::task::spawn_blocking(move || {
            entered_rx.recv_timeout(Duration::from_secs(20)).unwrap();
        })
        .await
        .unwrap();
        h.set_file_priority(1, FilePriority::Skip).await.unwrap();
        // The held check fails, as it could have for the old wanted set.
        verdict_tx
            .send(Err(std::io::Error::other("stale failure")))
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            let s = h.stats();
            assert_ne!(s.state, TorrentState::Error, "stale verdict applied: {s:?}");
            if matches!(s.state, TorrentState::Seeding | TorrentState::Finished) {
                break;
            }
            assert!(Instant::now() < deadline, "no progress: {s:?}");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        h.shutdown().await;
    }
}
