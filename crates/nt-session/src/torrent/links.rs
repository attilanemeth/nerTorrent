//! BEP 47 symlinks of one torrent (opt-in: `SessionConfig::symlinks` or
//! `AddTorrentOptions::symlinks`, see DECISIONS.md).
//!
//! * **Create** runs as a [`FileCheck::Symlinks`] job on the disk pool, never on a tokio
//!   worker, once the wanted payload is complete: when the download finishes
//!   (`on_complete`) and when an initial check or recheck ends complete (`finish_check`, which
//!   also covers a restart that finds everything on disk and links missing). Errors
//!   (`AlreadyExists`, a missing target, no symlink privilege on Windows) are logged and
//!   counted in [`TorrentStats`](crate::TorrentStats); they never fail the torrent. Links
//!   created before an error stay and stay owned.
//! * **Ownership** is the `OwnedLinks` record of the storage. After every job that changes it
//!   the job writes the record atomically (temp file, fsync, rename, fsync of the directory)
//!   to `<state_dir>/resume/<info-hash>.links`, never into the payload directory; an empty
//!   ownership deletes the record. The record is read and imported when the storage is
//!   bound (`Shared::import_links`, a blocking thread), so a restart owns exactly the links a
//!   previous run created and verified on disk. Without a state directory ownership is in
//!   memory only.
//! * **Remove** (`TorrentHandle::remove_symlinks`, called by delete-with-files before the
//!   payload goes) unlinks only owned links, then deletes the record, whatever the policy is
//!   now: it is driven by the record, not the policy. With policy `Create` the torrent's own
//!   ownership is used. Otherwise (the option was turned off after links were created) the
//!   record is read on a blocking thread; if it is missing or empty the reply is `Ok(0)` with
//!   no disk job, else a disk job builds a links-aware layout for this removal only, imports
//!   the record (identity from disk, target must equal the layout's) and unlinks what
//!   verifies. A link that fails stays recorded. The other links are still tried. A plain `Remove`
//!   (keep files) deletes the record with the torrent's other state files; after a failed
//!   removal the engine keeps it.
//! * **Relocation** carries ownership inside the storage; the record is rewritten after the
//!   move ends (moved or rolled back) and the move reply waits for it.
//!
//! A sequence number orders the record writes of one torrent: a job whose number is older
//! than the last record on disk skips its write.

use std::collections::BTreeMap;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};

use bytes::Bytes;
use nt_core::{Id20, PieceIndex};
use nt_metainfo::Metainfo;
use nt_storage::bound::{
    BoundFilePool, BoundFileStorage, FileIdentity, RemovalEvidence, SaveDirectory,
};
use nt_storage::{FileCheck, IoCallback, OwnedLinks, Storage, StorageLayout, SymlinkPolicy};
use tokio::sync::oneshot;
use tracing::{debug, info, warn};

use super::{Actor, IoEvent};
use crate::resume;
use crate::session::{layout_for, wants_links};

/// Reply of [`TorrentHandle::remove_symlinks`](crate::TorrentHandle::remove_symlinks).
pub(crate) type RemoveReply = oneshot::Sender<io::Result<usize>>;

/// What a link job does.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LinkTask {
    /// Create the missing links, then record ownership.
    Create,
    /// Only record ownership (after a relocation).
    Persist,
    /// Remove the owned links, then record (delete) ownership.
    Remove,
}

/// What a finished job reports.
#[derive(Debug, Default)]
pub(crate) struct LinkReport {
    created: usize,
    already_present: usize,
    skipped: usize,
    removed: usize,
    /// Links that failed to create or to remove (each is also an error of the job).
    failed: usize,
    /// The record could not be written or deleted.
    record_error: Option<io::Error>,
    /// Name of the thread the job ran on (tests check it is a disk worker).
    thread: Option<String>,
}

/// The result of a link job, sent back to the actor.
#[derive(Debug)]
pub(crate) struct LinkDone {
    task: LinkTask,
    report: LinkReport,
    result: io::Result<()>,
}

/// Link bookkeeping of the actor.
#[derive(Default)]
pub(super) struct LinkState {
    /// A job is on the disk pool (or queued for it).
    pending: bool,
    /// Creation was asked for while a job ran: run it again afterwards.
    pub(super) again: bool,
    /// The torrent is being deleted: no link is created any more.
    removed: bool,
    seq: u64,
    written: Arc<Mutex<u64>>,
    /// Removals waiting for the running job or a move.
    waiters: Vec<RemoveReply>,
    /// Links created in this run.
    pub(super) created: u32,
    /// Links skipped (or already present) by the last creation pass.
    pub(super) skipped: u32,
    /// Failed creation, removal or record writes in this run.
    pub(super) errors: u32,
}

impl LinkState {
    /// A job runs: moves wait for it.
    pub(super) fn busy(&self) -> bool {
        self.pending
    }
}

/// The storage a link job runs against: the torrent's bound storage plus where to record
/// ownership. Reads and writes pass through; only `process_symlinks` does link work.
struct LinkJob {
    skipped: Vec<bool>,
    bound: Arc<BoundFileStorage>,
    task: LinkTask,
    /// `<state_dir>/resume`, if the session keeps state.
    dir: Option<PathBuf>,
    wire_id: Id20,
    seq: u64,
    written: Arc<Mutex<u64>>,
    report: Arc<Mutex<LinkReport>>,
    /// Remove by the recorded ownership with a storage built for the job (policy is not
    /// `Create`, so the torrent's own storage knows no link entries).
    by_record: Option<RecordRemoval>,
    /// The torrent's guarded storage: while the job lives, the output reservation is held, so
    /// the shutdown (which waits for it) cannot report before the job's last record write.
    _hold: Option<Arc<dyn Storage>>,
}

/// What a removal driven by the record alone needs on the disk worker.
struct RecordRemoval {
    meta: Arc<Metainfo>,
    root: SaveDirectory,
    pool: Arc<BoundFilePool>,
    record: OwnedLinks,
}

impl RecordRemoval {
    /// A storage whose layout knows the link entries, with the recorded links imported
    /// (verified on disk; anything stale or foreign is dropped).
    fn storage(&self) -> io::Result<BoundFileStorage> {
        let layout = layout_for(&self.meta, SymlinkPolicy::Create).map_err(io::Error::other)?;
        let prepared = layout.output_path_keys_in(&self.root)?;
        let storage = BoundFileStorage::new(prepared, Arc::clone(&self.pool));
        storage.import_owned_links(&self.record);
        Ok(storage)
    }
}

/// Writes the ownership record of `bound` into `dir` (`<state_dir>/resume`), or deletes it
/// when nothing is owned.
fn write_record(dir: &Path, wire_id: Id20, bound: &BoundFileStorage) -> io::Result<()> {
    let owned = bound.export_owned_links().map_err(io::Error::other)?;
    if owned.entries().len() == 0 {
        resume::delete_links(dir, wire_id)
    } else {
        resume::save_links(dir, wire_id, &owned.encode())
    }
}

/// Removes the links recorded for a torrent that has no running actor (queued or never
/// started), with the checks of a removal by record: the layout is built with link entries
/// (policy `Create`), the record is imported (identity taken from disk, target must equal the
/// layout's) and only links that verify are unlinked; a replaced link stays. Then the record
/// is deleted, or rewritten with the links that could not be removed. Returns how many links
/// were removed. No record (or a torrent without usable link entries) is `Ok(0)` with no
/// disk work beyond reading the record. Blocking.
pub(crate) fn remove_recorded(
    state_dir: &Path,
    meta: Arc<Metainfo>,
    save_dir: &Path,
    allowed_save_root: Option<&Path>,
) -> io::Result<usize> {
    let wire_id = meta.info_hash.wire_id();
    remove_recorded_for_wire_id(state_dir, meta, wire_id, save_dir, allowed_save_root)
}

pub(crate) fn remove_recorded_for_wire_id(
    state_dir: &Path,
    meta: Arc<Metainfo>,
    wire_id: Id20,
    save_dir: &Path,
    allowed_save_root: Option<&Path>,
) -> io::Result<usize> {
    if !wants_links(&meta, SymlinkPolicy::Create) {
        return Ok(0);
    }
    let dir = resume::dir(state_dir);
    let record = resume::load_links(&dir, wire_id);
    if record.entries().len() == 0 {
        return Ok(0);
    }
    let root = match SaveDirectory::open_within(save_dir, allowed_save_root, false) {
        Ok(root) => root,
        // The save directory is gone, and the links with it.
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(0),
        Err(e) => return Err(e),
    };
    let removal = RecordRemoval {
        meta,
        root,
        pool: Arc::new(BoundFilePool::default()),
        record,
    };
    let storage = removal.storage()?;
    let (done, error) = storage.remove_symlinks_counted();
    // The links a failed removal could not unlink stay in the record.
    write_record(&dir, wire_id, &storage)?;
    error.map_or(Ok(done.removed), Err)
}

pub(crate) fn capture_removal_links(
    state_dir: Option<&Path>,
    meta: &Metainfo,
    wire_id: Id20,
    root: &SaveDirectory,
) -> io::Result<BTreeMap<PathBuf, FileIdentity>> {
    let Some(state_dir) = state_dir.filter(|_| wants_links(meta, SymlinkPolicy::Create)) else {
        return Ok(BTreeMap::new());
    };
    let record = resume::load_links(&resume::dir(state_dir), wire_id);
    if record.entries().len() == 0 {
        return Ok(BTreeMap::new());
    }
    layout_for(meta, SymlinkPolicy::Create)
        .map_err(io::Error::other)?
        .recorded_removal_links(root, &record)
}

pub(crate) fn remove_journaled_links(
    meta: &Metainfo,
    root: &SaveDirectory,
    expected: impl Fn(&Path) -> Option<RemovalEvidence>,
    attempt: nt_storage::bound::RemovalAttempt,
) -> io::Result<()> {
    layout_for(meta, SymlinkPolicy::Create)
        .map_err(io::Error::other)?
        .remove_journaled_links(root, expected, attempt)
}

impl LinkJob {
    /// Writes the ownership record (or deletes it when nothing is owned), unless a newer
    /// record is already on disk.
    fn record(&self, bound: &BoundFileStorage) -> io::Result<()> {
        let Some(dir) = &self.dir else {
            return Ok(());
        };
        let mut written = self.written.lock().unwrap_or_else(PoisonError::into_inner);
        if self.seq < *written {
            return Ok(());
        }
        write_record(dir, self.wire_id, bound)?;
        *written = self.seq;
        Ok(())
    }

    /// Removes the storage's owned links, going on past failures; the first error comes back.
    fn remove(&self, bound: &BoundFileStorage, report: &mut LinkReport) -> Option<io::Error> {
        let (done, error) = bound.remove_symlinks_counted();
        report.removed = done.removed;
        report.failed = done.failed;
        error
    }

    fn run(&self) -> io::Result<()> {
        #[cfg(test)]
        super::write_gate::pass(super::write_gate::Point::Links, self.wire_id);
        let mut report = LinkReport {
            thread: std::thread::current().name().map(str::to_owned),
            ..LinkReport::default()
        };
        let mut removal_storage = None;
        let result = match self.task {
            LinkTask::Create => {
                let (c, error) = self.bound.create_symlinks_counted_except(&self.skipped);
                report.created = c.created;
                report.already_present = c.already_present;
                report.skipped = c.skipped_policy + c.skipped_neutralized + c.skipped_unsupported;
                report.failed = c.failed;
                error.map_or(Ok(()), Err)
            }
            LinkTask::Persist => Ok(()),
            LinkTask::Remove => match &self.by_record {
                None => Ok(self.remove(&self.bound, &mut report)),
                Some(by_record) => by_record.storage().map(|storage| {
                    let error = self.remove(&storage, &mut report);
                    removal_storage = Some(storage);
                    error
                }),
            }
            .and_then(|error| error.map_or(Ok(()), Err)),
        };
        // Whatever happened, links created or kept so far are recorded (the links a failed
        // removal could not unlink stay in the record). A job whose storage could not even be
        // built leaves the record as it is.
        let bound = removal_storage.as_ref().unwrap_or(&self.bound);
        if (self.by_record.is_none() || removal_storage.is_some())
            && let Err(e) = self.record(bound)
        {
            report.record_error = Some(e);
        }
        *self.report.lock().unwrap_or_else(PoisonError::into_inner) = report;
        result
    }
}

impl Storage for LinkJob {
    fn layout(&self) -> &StorageLayout {
        self.bound.layout()
    }

    fn write(&self, piece: PieceIndex, offset: u32, blocks: &[Bytes]) -> io::Result<()> {
        self.bound.write(piece, offset, blocks)
    }

    fn read(&self, piece: PieceIndex, offset: u32, len: u32) -> io::Result<Bytes> {
        self.bound.read(piece, offset, len)
    }

    fn flush(&self) -> io::Result<()> {
        self.bound.flush()
    }

    fn process_symlinks(&self) -> io::Result<()> {
        self.run()
    }
}

impl Actor {
    /// Links are wanted for this torrent: policy `Create` and a link entry with a target.
    fn links_enabled(&self) -> bool {
        self.symlinks == SymlinkPolicy::Create
            && self.bound.is_some()
            && self
                .meta
                .as_ref()
                .is_some_and(|m| wants_links(m, self.symlinks))
    }

    /// The wanted payload is complete: create the links (once at a time).
    pub(super) fn create_links(&mut self) {
        if !self.links_enabled() || self.links.removed {
            return;
        }
        if self.links.pending || self.removal.is_some() {
            self.links.again = true;
            return;
        }
        self.submit_links(LinkTask::Create);
    }

    /// Records the ownership of a freshly installed storage after a move.
    pub(super) fn persist_links(&mut self) {
        if !self.links_enabled() || self.links.removed {
            return;
        }
        self.links.again = false;
        self.submit_links(LinkTask::Persist);
    }

    fn submit_links(&mut self, task: LinkTask) {
        self.submit_job(task, None);
    }

    fn submit_job(&mut self, task: LinkTask, by_record: Option<RecordRemoval>) {
        let Some(bound) = &self.bound else {
            return;
        };
        self.links.pending = true;
        self.links.seq += 1;
        let report = Arc::new(Mutex::new(LinkReport::default()));
        let job = Arc::new(LinkJob {
            skipped: if task == LinkTask::Create {
                self.file_prio
                    .iter()
                    .map(|&priority| priority == nt_picker::Priority::Skip)
                    .collect()
            } else {
                Vec::new()
            },
            bound: Arc::clone(&bound.storage),
            task,
            dir: self.ckpt.dir.clone(),
            wire_id: self.ctx.info_hash,
            seq: self.links.seq,
            written: Arc::clone(&self.links.written),
            report: Arc::clone(&report),
            by_record,
            _hold: Some(Arc::clone(&self.ctx.storage)),
        });
        let io = self.ctx.io.clone();
        let on_done: IoCallback = Box::new(move |result| {
            let report =
                std::mem::take(&mut *report.lock().unwrap_or_else(PoisonError::into_inner));
            let _ = io.send(IoEvent::LinksDone(Box::new(LinkDone {
                task,
                report,
                result,
            })));
        });
        self.submit_file_check_for(job, FileCheck::Symlinks, on_done);
    }

    /// Removes the owned links (for delete-with-files). The torrent creates no link after
    /// this. Waits for a running link job or move first.
    pub(super) fn on_remove_links(&mut self, reply: RemoveReply) {
        if self.seed_only() {
            let _ = reply.send(Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "seed-only payload links are read-only",
            )));
            return;
        }
        self.links.removed = true;
        self.links.again = false;
        self.links.waiters.push(reply);
        self.run_link_removal();
    }

    /// Starts the removal asked for earlier, if nothing blocks it.
    pub(super) fn run_link_removal(&mut self) {
        if self.links.waiters.is_empty()
            || self.links.pending
            || self.mv.is_some()
            || self.removal.is_some()
        {
            return;
        }
        if self.bound.is_none() {
            self.reply_removed(0);
            return;
        }
        if self.links_enabled() {
            self.submit_links(LinkTask::Remove);
            return;
        }
        // The policy is not `Create` (never was, or the option was turned off after links
        // were created): the record decides. Read it off the runtime.
        let (Some(dir), Some(meta)) = (self.ckpt.dir.clone(), &self.meta) else {
            self.reply_removed(0);
            return;
        };
        if !wants_links(meta, SymlinkPolicy::Create) {
            self.reply_removed(0);
            return;
        }
        self.links.pending = true;
        let (io, wire_id) = (self.ctx.io.clone(), self.ctx.info_hash);
        tokio::task::spawn_blocking(move || {
            let record = resume::load_links(&dir, wire_id);
            let _ = io.send(IoEvent::LinksRecord(record));
        });
    }

    fn reply_removed(&mut self, removed: usize) {
        for w in self.links.waiters.drain(..) {
            let _ = w.send(Ok(removed));
        }
    }

    /// The record of a removal that runs without the `Create` policy has been read: nothing
    /// recorded means nothing to do (no disk job), else a job removes what it verifies.
    pub(super) fn on_links_record(&mut self, record: OwnedLinks) {
        self.links.pending = false;
        let recorded = record.entries().len() > 0;
        let by_record = recorded
            .then(|| {
                let (bound, meta) = (self.bound.as_ref()?, self.meta.as_ref()?);
                Some(RecordRemoval {
                    meta: Arc::clone(meta),
                    root: bound.storage.save_directory().clone(),
                    pool: Arc::clone(&self.shared.bound),
                    record,
                })
            })
            .flatten();
        match by_record {
            Some(by_record) => self.submit_job(LinkTask::Remove, Some(by_record)),
            None => {
                self.reply_removed(0);
                self.publish();
                self.advance_move();
            }
        }
    }

    pub(super) fn on_links_done(&mut self, done: LinkDone) {
        let LinkDone {
            task,
            report,
            result,
        } = done;
        self.links.pending = false;
        debug!(?task, thread = ?report.thread, "symlink job finished");
        // One error per failed link, or one for a job that failed as a whole.
        if result.is_err() {
            self.links.errors += u32::try_from(report.failed.max(1)).unwrap_or(u32::MAX);
        }
        if let Some(e) = &report.record_error {
            self.links.errors += 1;
            warn!(error = %e, "cannot update the symlink ownership record");
        }
        match task {
            LinkTask::Create => {
                self.links.created += u32::try_from(report.created).unwrap_or(u32::MAX);
                self.links.skipped =
                    u32::try_from(report.skipped + report.already_present).unwrap_or(u32::MAX);
                match &result {
                    Ok(()) => info!(
                        name = %self.name(),
                        created = report.created,
                        already_present = report.already_present,
                        skipped = report.skipped,
                        "symlinks created"
                    ),
                    Err(e) => {
                        warn!(name = %self.name(), error = %e, "cannot create all symlinks");
                    }
                }
            }
            LinkTask::Persist => {}
            LinkTask::Remove => {
                if let Err(e) = &result {
                    warn!(name = %self.name(), error = %e, "cannot remove all owned symlinks");
                }
                let kind = result.as_ref().err().map(io::Error::kind);
                let message = result.as_ref().err().map(ToString::to_string);
                let removed = report.removed;
                for w in self.links.waiters.drain(..) {
                    let _ = w.send(match (&kind, &message) {
                        (Some(kind), Some(message)) => Err(io::Error::new(*kind, message.clone())),
                        _ => Ok(removed),
                    });
                }
            }
        }
        if std::mem::take(&mut self.links.again) {
            self.create_links();
        }
        self.run_link_removal();
        self.publish();
        self.advance_move();
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use std::time::Duration;

    use nt_bencode::OwnedValue;
    use nt_metainfo::Metainfo;
    use nt_storage::FileCheckJob;
    use nt_storage::bound::SaveDirectory;

    use super::*;
    use crate::config::SessionConfig;
    use crate::session::{Session, layout_for};

    fn meta(data: &[u8]) -> Metainfo {
        let piece = 16 * 1024;
        let pieces: Vec<u8> = data
            .chunks(piece)
            .flat_map(|c| nt_hash::sha1(c).0)
            .collect();
        let file = OwnedValue::dict()
            .with("length", data.len() as i64)
            .with("path", vec![OwnedValue::from("payload")]);
        let link = OwnedValue::dict()
            .with("attr", "l")
            .with("length", 0i64)
            .with("path", vec![OwnedValue::from("link")])
            .with("symlink path", vec![OwnedValue::from("payload")]);
        let info = OwnedValue::dict()
            .with("files", vec![file, link])
            .with("name", "t")
            .with("piece length", piece as i64)
            .with("pieces", pieces);
        Metainfo::from_bytes(&OwnedValue::dict().with("info", info).to_bytes()).unwrap()
    }

    /// Link creation, the ownership record and removal run on a disk worker thread, through
    /// the same `FileCheck` job the actor submits.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn link_jobs_run_on_the_disk_pool() {
        let session = Session::new(SessionConfig {
            listen_addr: None,
            enable_trackers: false,
            enable_dht: false,
            enable_portmap: false,
            ..SessionConfig::default()
        })
        .await
        .unwrap();
        let (save, state) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let data = vec![7u8; 20_000];
        let m = meta(&data);
        std::fs::create_dir_all(save.path().join("t")).unwrap();
        std::fs::write(save.path().join("t").join("payload"), &data).unwrap();
        let layout = layout_for(&m, SymlinkPolicy::Create).unwrap();
        let prepared = layout
            .output_path_keys_in(&SaveDirectory::open(save.path()).unwrap())
            .unwrap();
        let bound = session
            .shared
            .bound_storage(prepared, nt_storage::Preallocation::Sparse);
        let wire_id = m.info_hash.wire_id();
        let dir = state.path().join("resume");
        let written = Arc::new(Mutex::new(0));
        let mut threads = Vec::new();
        for (seq, task) in [(1, LinkTask::Create), (2, LinkTask::Remove)] {
            let report = Arc::new(Mutex::new(LinkReport::default()));
            let job = Arc::new(LinkJob {
                skipped: Vec::new(),
                bound: Arc::clone(&bound),
                task,
                dir: Some(dir.clone()),
                wire_id,
                seq,
                written: Arc::clone(&written),
                report: Arc::clone(&report),
                by_record: None,
                _hold: None,
            });
            let (tx, rx) = oneshot::channel();
            let submitted = session.shared.disk.try_submit_file_check(FileCheckJob {
                storage: job,
                check: FileCheck::Symlinks,
                on_done: Box::new(move |r| {
                    let _ = tx.send(r);
                }),
            });
            assert!(submitted.is_ok());
            tokio::time::timeout(Duration::from_secs(10), rx)
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            let report = std::mem::take(&mut *report.lock().unwrap());
            assert!(report.record_error.is_none());
            match task {
                LinkTask::Create => {
                    assert_eq!(report.created, 1);
                    assert!(dir.join(format!("{wire_id}.links")).is_file());
                }
                _ => {
                    assert_eq!(report.removed, 1);
                    assert!(!dir.join(format!("{wire_id}.links")).exists());
                }
            }
            threads.push(report.thread.unwrap());
        }
        assert!(
            threads.iter().all(|t| t.starts_with("nt-disk-")),
            "{threads:?}"
        );
        assert!(
            !std::thread::current()
                .name()
                .is_some_and(|t| t.starts_with("nt-disk-"))
        );
    }

    /// A session with a state dir, a torrent of `data` complete on disk, and its handle.
    async fn seeded(
        data: &[u8],
        symlinks: SymlinkPolicy,
        gate: impl FnOnce(Id20) -> Arc<crate::torrent::lengths_gate::Gate>,
    ) -> (
        Session,
        crate::TorrentHandle,
        Metainfo,
        PathBuf,
        Arc<crate::torrent::lengths_gate::Gate>,
        [tempfile::TempDir; 2],
    ) {
        let (save, state) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let m = meta(data);
        std::fs::create_dir_all(save.path().join("t")).unwrap();
        std::fs::write(save.path().join("t").join("payload"), data).unwrap();
        let gate = gate(m.info_hash.wire_id());
        let session = Session::new(SessionConfig {
            listen_addr: None,
            enable_trackers: false,
            enable_dht: false,
            enable_portmap: false,
            state_dir: Some(state.path().to_path_buf()),
            checkpoint_interval: Duration::from_millis(100),
            symlinks,
            ..SessionConfig::default()
        })
        .await
        .unwrap();
        let h = session.add_torrent(m.clone(), save.path()).unwrap();
        let resume = state.path().join("resume");
        (session, h, m, resume, gate, [save, state])
    }

    async fn wait_entered(gate: &crate::torrent::lengths_gate::Gate) {
        let deadline = std::time::Instant::now() + Duration::from_secs(20);
        while gate.entered() < 1 {
            assert!(std::time::Instant::now() < deadline, "the job never ran");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    /// The shutdown does not report while `gate` holds a state write; once it is open the
    /// shutdown finishes and a state removal leaves nothing behind.
    async fn shutdown_waits_for(
        session: &Session,
        h: crate::TorrentHandle,
        m: &Metainfo,
        resume: &Path,
        gate: &crate::torrent::lengths_gate::Gate,
    ) {
        let mut shutdown = tokio::spawn(async move { h.shutdown().await });
        assert!(
            tokio::time::timeout(Duration::from_millis(300), &mut shutdown)
                .await
                .is_err(),
            "the shutdown did not wait for the state write"
        );
        gate.open();
        tokio::time::timeout(Duration::from_secs(20), shutdown)
            .await
            .unwrap()
            .unwrap();
        session
            .remove_torrent_state(m.info_hash, false)
            .await
            .unwrap();
        let left: Vec<_> = std::fs::read_dir(resume)
            .map(|d| d.map(|e| e.unwrap().path()).collect())
            .unwrap_or_default();
        assert!(left.is_empty(), "state file came back: {left:?}");
    }

    /// A link job holds the output reservation: the shutdown (which a state removal follows)
    /// waits for its last record write.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_running_link_job_delays_the_shutdown_until_its_record_is_written() {
        let data = vec![9u8; 20_000];
        let (session, h, m, resume, gate, _dirs) = seeded(&data, SymlinkPolicy::Create, |ih| {
            crate::torrent::write_gate::install(crate::torrent::write_gate::Point::Links, ih)
        })
        .await;
        wait_entered(&gate).await;
        shutdown_waits_for(&session, h, &m, &resume, &gate).await;
    }

    /// The recheck's invalidated record is written before the shutdown reports, so the state
    /// removal after it cannot be undone by it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_recheck_invalidate_write_delays_the_shutdown_until_it_is_done() {
        let data = vec![8u8; 20_000];
        let (session, h, m, resume, gate, _dirs) = seeded(&data, SymlinkPolicy::Skip, |ih| {
            crate::torrent::write_gate::install(crate::torrent::write_gate::Point::Invalidate, ih)
        })
        .await;
        let deadline = std::time::Instant::now() + Duration::from_secs(20);
        while !(h.stats().state == crate::TorrentState::Seeding && h.stats().durable) {
            assert!(std::time::Instant::now() < deadline, "{:?}", h.stats());
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        h.recheck().await.unwrap();
        wait_entered(&gate).await;
        shutdown_waits_for(&session, h, &m, &resume, &gate).await;
    }
}
