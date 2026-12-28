//! File selection below the torrent actor: skipped files are not created on disk.
//!
//! [`SelectiveStorage`] wraps the torrent's [`BoundFileStorage`]. A file the user skipped
//! (`Priority::Skip`) that does not exist on disk is *diverted*: the bytes of the pieces it
//! shares with a wanted file ("boundary pieces") cannot be dropped, because those pieces must
//! be downloaded and verified as a whole, so the skipped file's share of such a piece is kept
//! in a per-torrent **parts** store instead of in the real file.
//!
//! * Parts live in `<state_dir>/parts/<info-hash>.parts` (data) and `.idx` (the list of pieces
//!   in slot order). They are our own files, not payload paths, so the save directory's
//!   reservation and no-follow rules do not apply to them. Without a state dir the parts are
//!   kept in memory (such a session has no resume record either).
//! * A boundary piece gets one slot of `piece_length` bytes; a piece wholly inside one file
//!   never does. The slot of piece `p` holds the skipped files' bytes of `p` at their offset
//!   inside the piece, so the mapping needs no table beyond `piece -> slot`.
//! * Unskipping a diverted file ([`Selection::apply`]) copies its bytes out of the slots of
//!   its first and last piece into the real file, which creates it. A write into the interior
//!   of a diverted file (a piece that was in flight when the file was skipped, so it can only
//!   be a leftover) is deferred until the actor has drained old work and invalidated trust;
//!   the same verified merge and following full check then materialize the file.
//! * A skipped file that already exists on disk keeps serving reads and writes. Writes
//!   extend it only as far as the written bytes, regardless of the preallocation mode.
//! * Only wanted zero-length files are created. A zero-length file is created when
//!   unskipped, with no need for the parts store.
//!
//! Locking: every I/O call holds the state read lock for its whole duration (disk threads,
//! never an async worker); [`Selection::apply`] takes the write lock, so a divert or merge is
//! atomic with respect to reads and writes. Nothing here holds a lock across an `.await`.

use std::collections::{BTreeSet, HashMap};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard};

use bytes::{Bytes, BytesMut};
use nt_core::{Bitfield, PieceIndex};
use nt_metainfo::Metainfo;
use nt_picker::Priority;
use nt_storage::bound::BoundFileStorage;
use nt_storage::read_batch::ReadBatch;
use nt_storage::{FileSlice, Storage, StorageLayout};

use crate::parts_index;

/// Test seam: holds the next `verify_file_lengths` of the torrent whose first layout file is
/// `key`, reports that it is running, and returns the verdict the test sends instead of the
/// real one. This lets a test change the selection while a length check is in flight.
#[cfg(test)]
pub(crate) struct VerifyHold {
    pub(crate) entered: std::sync::mpsc::Sender<()>,
    pub(crate) verdict: std::sync::mpsc::Receiver<io::Result<()>>,
}

#[cfg(test)]
pub(crate) static VERIFY_HOLDS: Mutex<Vec<(PathBuf, VerifyHold)>> = Mutex::new(Vec::new());

/// Directory of the parts files under the session's state directory.
pub(crate) fn parts_dir(state_dir: &Path) -> PathBuf {
    state_dir.join("parts")
}

/// `layout` file index of every file of `meta` (priorities from the API use metainfo indices).
/// A v2-only layout interleaves nonempty virtual padding files. Zero-length symlinks
/// still have metainfo indices. A v1 or hybrid layout is one to one.
pub(crate) fn meta_to_layout(meta: &Metainfo, layout: &StorageLayout) -> Vec<usize> {
    if crate::v2::is_v2_only(meta) {
        layout
            .files()
            .iter()
            .enumerate()
            .filter(|(_, f)| !is_v2_layout_padding(f))
            .map(|(i, _)| i)
            .collect()
    } else {
        (0..layout.files().len()).collect()
    }
}

pub(crate) fn is_v2_layout_padding(file: &nt_storage::LayoutFile) -> bool {
    file.pad && file.length > 0
}

/// The priority of every piece: the highest priority of the non-padding files it overlaps.
/// A piece that overlaps no real file (padding only) stays `Normal`, so it is still fetched.
pub(crate) fn piece_priorities(layout: &StorageLayout, files: &[Priority]) -> Vec<Priority> {
    let n = layout.num_pieces() as usize;
    let pl = u64::from(layout.piece_length());
    let mut out: Vec<Option<Priority>> = vec![None; n];
    let mut start = 0u64;
    for (i, f) in layout.files().iter().enumerate() {
        let (first, end) = (start, start + f.length);
        start = end;
        if f.pad || f.length == 0 {
            continue;
        }
        let prio = files.get(i).copied().unwrap_or_default();
        let a = (first / pl) as usize;
        let b = (end.div_ceil(pl) as usize).min(n);
        for slot in out.get_mut(a..b).unwrap_or_default() {
            *slot = Some(slot.map_or(prio, |p| p.max(prio)));
        }
    }
    out.into_iter().map(Option::unwrap_or_default).collect()
}

/// The resume record's byte for a priority (libtorrent's scale: 0 skip, 4 default, 7 top).
pub(crate) fn priority_byte(p: Priority) -> u8 {
    match p {
        Priority::Skip => 0,
        Priority::Low => 1,
        Priority::Normal => 4,
        Priority::High => 7,
    }
}

/// Inverse of [`priority_byte`]: 1-3 are low, 4 normal, 5-7 high.
pub(crate) fn byte_priority(b: u8) -> Priority {
    match b {
        0 => Priority::Skip,
        1..=3 => Priority::Low,
        4 => Priority::Normal,
        _ => Priority::High,
    }
}

pub(crate) fn saved_priorities(layout: &StorageLayout, bytes: &[u8]) -> Option<Vec<Priority>> {
    (bytes.len() == layout.files().len())
        .then(|| bytes.iter().copied().map(byte_priority).collect())
}

/// Applies the sparse add overrides on top of BEP 53, then maps to the storage layout.
pub(crate) fn add_priorities(
    meta: &Metainfo,
    layout: &StorageLayout,
    select_only: Option<Vec<Priority>>,
    overrides: &[(usize, Priority)],
) -> Option<Vec<Priority>> {
    if select_only.is_none() && overrides.is_empty() {
        return None;
    }
    let mut by_meta = select_only.unwrap_or_else(|| vec![Priority::Normal; meta.files.len()]);
    for &(index, priority) in overrides {
        *by_meta.get_mut(index)? = priority;
    }
    let mut priorities = vec![Priority::Normal; layout.files().len()];
    for (index, priority) in meta_to_layout(meta, layout).into_iter().zip(by_meta) {
        priorities[index] = priority;
    }
    Some(priorities)
}

/// Shared selection state of one torrent: which files are skipped and which are diverted.
pub(crate) struct Selection {
    inner: Arc<BoundFileStorage>,
    state: RwLock<State>,
    parts: Mutex<Option<Parts>>,
    /// `<state_dir>/parts` and the file stem, or `None` for in-memory parts.
    parts_at: Option<(PathBuf, String)>,
    /// Test seams for payload errors during a selection change.
    #[cfg(test)]
    fail_stat: Mutex<Option<io::Error>>,
    #[cfg(test)]
    fail_sync: Mutex<Option<io::Error>>,
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum ApplyError {
    #[error("{1}")]
    Payload(Option<usize>, io::Error),
    #[error("{0}")]
    Parts(io::Error),
}

/// Preserves parts-store provenance through the generic disk job callbacks.
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub(crate) struct PartsIoError(#[source] pub(crate) io::Error);

fn parts_error(error: io::Error) -> io::Error {
    io::Error::new(error.kind(), PartsIoError(error))
}

fn copy_io_error(error: &io::Error) -> io::Error {
    error.raw_os_error().map_or_else(
        || io::Error::new(error.kind(), error.to_string()),
        io::Error::from_raw_os_error,
    )
}

impl std::fmt::Debug for Selection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Selection").finish_non_exhaustive()
    }
}

struct State {
    /// Per layout file: the user skipped it.
    skipped: Vec<bool>,
    /// Per layout file: skipped and absent from disk; its boundary bytes are in the parts.
    diverted: Vec<bool>,
    ndiverted: usize,
    /// Files whose merged boundary bytes have yet to be synced.
    unsynced_merges: BTreeSet<usize>,
    /// A new binding must rewrite these bytes before its flush can make them durable.
    replay_merges: bool,
    /// An interior write asked to materialize this file; the actor must drain and recheck first.
    pending_materialize: Option<usize>,
}

impl Selection {
    pub(crate) fn new(
        inner: Arc<BoundFileStorage>,
        parts_at: Option<(PathBuf, String)>,
    ) -> Arc<Self> {
        let n = inner.layout().files().len();
        Arc::new(Self {
            inner,
            state: RwLock::new(State {
                skipped: vec![false; n],
                diverted: vec![false; n],
                ndiverted: 0,
                unsynced_merges: BTreeSet::new(),
                replay_merges: false,
                pending_materialize: None,
            }),
            parts: Mutex::new(None),
            parts_at,
            #[cfg(test)]
            fail_stat: Mutex::new(None),
            #[cfg(test)]
            fail_sync: Mutex::new(None),
        })
    }

    /// A selection over `inner` (after a move or recovery) that takes over the selection
    /// state, unsynced merges and parts store. Call it while no I/O is running. Use the
    /// returned selection for subsequent I/O.
    pub(crate) fn rebind(&self, inner: Arc<BoundFileStorage>) -> Arc<Self> {
        let st = self.read();
        let parts = self
            .parts
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        Arc::new(Self {
            inner,
            state: RwLock::new(State {
                skipped: st.skipped.clone(),
                diverted: st.diverted.clone(),
                ndiverted: st.ndiverted,
                unsynced_merges: st.unsynced_merges.clone(),
                replay_merges: !st.unsynced_merges.is_empty(),
                pending_materialize: st.pending_materialize,
            }),
            parts: Mutex::new(parts),
            parts_at: self.parts_at.clone(),
            #[cfg(test)]
            fail_stat: Mutex::new(None),
            #[cfg(test)]
            fail_sync: Mutex::new(None),
        })
    }

    /// The selective storage over this selection.
    pub(crate) fn storage(self: &Arc<Self>) -> Arc<SelectiveStorage> {
        Arc::new(SelectiveStorage::new(Arc::clone(self)))
    }

    fn read(&self) -> RwLockReadGuard<'_, State> {
        self.state.read().unwrap_or_else(PoisonError::into_inner)
    }

    fn write(&self) -> RwLockWriteGuard<'_, State> {
        self.state.write().unwrap_or_else(PoisonError::into_inner)
    }

    fn with_parts<T>(&self, f: impl FnOnce(&mut Parts) -> io::Result<T>) -> io::Result<T> {
        let mut guard = self.parts.lock().unwrap_or_else(PoisonError::into_inner);
        if guard.is_none() {
            let layout = self.inner.layout();
            *guard = Some(Parts::open(
                self.parts_at.as_ref(),
                layout.piece_length(),
                layout.num_pieces(),
            )?);
        }
        match guard.as_mut() {
            Some(p) => f(p),
            None => Err(io::Error::other("parts store unavailable")),
        }
    }

    /// Makes the skipped set `skipped` (per layout file) current: diverts newly skipped files
    /// that are absent from disk, merges newly wanted diverted files and creates newly
    /// wanted zero-length files.
    /// Blocking (stats files, may copy a few pieces); run on a blocking or disk thread.
    ///
    /// This test helper treats every piece as unverified, preserving partial spill
    /// slots. The torrent actor uses [`Selection::apply_with_verified`] so a verified merge
    /// cannot manufacture bytes from a short or missing slot.
    ///
    /// # Errors
    /// I/O errors while inspecting a file, reading the parts or writing the real file.
    #[cfg(test)]
    pub(crate) fn apply(&self, skipped: &[bool]) -> Result<(), ApplyError> {
        self.apply_inner(skipped, None)
    }

    /// Applies a selection with the pieces whose current bytes are already trusted.
    /// Verified boundary ranges must be read in full; unverified ranges retain partial-spill
    /// semantics. The actor drains and rechecks a diverted merge before trusting the result.
    pub(crate) fn apply_with_verified(
        &self,
        skipped: &[bool],
        verified: &Bitfield,
    ) -> Result<(), ApplyError> {
        self.apply_inner(skipped, Some(verified))
    }

    /// Whether applying this selection can merge sidecar bytes into payload files. Such a
    /// merge needs the actor's recheck drain before any old have-bit or checkpoint can trust
    /// the changed backing store.
    pub(crate) fn needs_merge_recheck(&self, skipped: &[bool]) -> bool {
        let st = self.read();
        if st.replay_merges || !st.unsynced_merges.is_empty() || st.pending_materialize.is_some() {
            return true;
        }
        self.inner
            .layout()
            .files()
            .iter()
            .enumerate()
            .any(|(i, file)| {
                !file.pad
                    && file.length != 0
                    && st.skipped[i]
                    && st.diverted[i]
                    && !skipped.get(i).copied().unwrap_or(false)
            })
    }

    /// Whether an interior write is waiting for the actor's merge recheck.
    pub(crate) fn materialize_pending(&self) -> bool {
        self.read().pending_materialize.is_some()
    }

    fn apply_inner(&self, skipped: &[bool], verified: Option<&Bitfield>) -> Result<(), ApplyError> {
        let mut st = self.write();
        if let Some(file) = st.pending_materialize {
            self.merge(&mut st, file, verified)?;
            st.pending_materialize = None;
        }
        if st.replay_merges {
            for &file in &st.unsynced_merges {
                self.copy_boundaries(file, verified)?;
            }
            st.replay_merges = false;
        }
        let layout = self.inner.layout();
        for (i, f) in layout.files().iter().enumerate() {
            let now = skipped.get(i).copied().unwrap_or(false);
            let was = st.skipped[i];
            if f.pad {
                st.skipped[i] = now;
                continue;
            }
            if f.length == 0 {
                if was && !now {
                    self.inner
                        .create_empty_file(i)
                        .map_err(|e| ApplyError::Payload(Some(i), e))?;
                }
            } else if now && !was {
                #[cfg(test)]
                if let Some(error) = self
                    .fail_stat
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .take()
                {
                    return Err(ApplyError::Payload(Some(i), error));
                }
                if self
                    .inner
                    .file_stat(i)
                    .map_err(|e| ApplyError::Payload(Some(i), e))?
                    .is_none()
                {
                    st.diverted[i] = true;
                    st.ndiverted += 1;
                }
            } else if !now && was && st.diverted[i] {
                self.merge(&mut st, i, verified)?;
            }
            st.skipped[i] = now;
        }
        self.finish_merges(&mut st)
            .map_err(|e| ApplyError::Payload(None, e))
    }

    #[cfg(test)]
    pub(crate) fn fail_next_selection_stat(&self, error: io::Error) {
        *self
            .fail_stat
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(error);
    }

    #[cfg(test)]
    pub(crate) fn fail_next_merge_sync(&self, error: io::Error) {
        *self
            .fail_sync
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(error);
    }

    /// Sync each batch before later writes can replace its boundary bytes. Drop the parts
    /// store only once all merges are durable and no file still uses it.
    fn finish_merges(&self, st: &mut State) -> io::Result<()> {
        if !st.unsynced_merges.is_empty() {
            #[cfg(test)]
            if let Some(error) = self
                .fail_sync
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .take()
            {
                return Err(error);
            }
            self.inner.flush()?;
            st.unsynced_merges.clear();
        }
        if st.ndiverted == 0 {
            self.drop_parts();
        }
        Ok(())
    }

    /// True once at least one file is diverted (its data is partly in the parts store).
    #[cfg(test)]
    pub(crate) fn diverted(&self) -> usize {
        self.read().ndiverted
    }

    /// Layout files whose reads come from the retained parts store.
    pub(crate) fn diverted_files(&self) -> Option<Vec<bool>> {
        let st = self.read();
        (st.ndiverted != 0).then(|| st.diverted.clone())
    }

    /// A sidecar sync failed and no full recheck has revalidated its contents since then.
    pub(crate) fn has_parts_writeback_error(&self) -> bool {
        self.parts
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
            .is_some_and(|parts| parts.writeback_error.is_some())
    }

    /// Marks the sidecar as read by a full recheck. The old error remains sticky until a
    /// real sync succeeds, so this alone never makes the torrent durable or checkpointable.
    pub(crate) fn mark_parts_revalidated(&self) {
        let mut guard = self.parts.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(parts) = guard.as_mut() {
            parts.revalidated = true;
        }
    }

    /// Copies the parts of diverted file `file` into the real file and ends the diversion.
    fn merge(
        &self,
        st: &mut State,
        file: usize,
        verified: Option<&Bitfield>,
    ) -> Result<(), ApplyError> {
        if !st.diverted[file] {
            return Ok(());
        }
        if self.copy_boundaries(file, verified)? {
            st.unsynced_merges.insert(file);
        }
        st.diverted[file] = false;
        st.ndiverted -= 1;
        Ok(())
    }

    /// Returns whether any boundary bytes were written. Only a verified range requires an
    /// exact sidecar read; an incomplete download may legitimately have a partial slot.
    fn copy_boundaries(
        &self,
        file: usize,
        verified: Option<&Bitfield>,
    ) -> Result<bool, ApplyError> {
        let layout = self.inner.layout();
        let pl = u64::from(layout.piece_length());
        let start: u64 = layout.files()[..file].iter().map(|f| f.length).sum();
        let end = start + layout.files()[file].length;
        let (first, last) = (start / pl, (end - 1) / pl);
        let mut copied = false;
        for piece in [first, last] {
            let p_start = piece * pl;
            let a = start.max(p_start);
            let b = end.min(p_start + pl);
            if a >= b {
                continue;
            }
            // Offsets and lengths are inside one piece, so they fit `u32`.
            let (off, len) = ((a - p_start) as u32, (b - a) as usize);
            let required = verified.is_some_and(|bits| bits.get(piece as u32));
            let mut buf = vec![0; len];
            let found = self
                .with_parts(|p| {
                    let result = if required {
                        p.read_exact(piece as u32, off, &mut buf)
                    } else {
                        p.read(piece as u32, off, &mut buf)
                    };
                    match result {
                        Ok(()) => Ok(true),
                        Err(e) if !required && e.kind() == io::ErrorKind::NotFound => Ok(false),
                        Err(e) => Err(e),
                    }
                })
                .map_err(ApplyError::Parts)?;
            if found {
                self.inner
                    .write(PieceIndex(piece as u32), off, &[Bytes::from(buf)])
                    .map_err(|e| ApplyError::Payload(Some(file), e))?;
                copied = true;
            }
            if first == last {
                break;
            }
        }
        Ok(copied)
    }

    fn drop_parts(&self) {
        let mut guard = self.parts.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(parts) = guard.take() {
            parts.destroy();
        } else if let Some((dir, stem)) = &self.parts_at {
            let _ = fs::remove_file(dir.join(format!("{stem}.parts")));
            let _ = fs::remove_file(dir.join(format!("{stem}.idx")));
        }
    }

    /// Defers an interior write until the actor has drained old work and invalidated trust.
    /// `apply_inner` performs the merge with the saved verified bitfield and the following full
    /// check revalidates every changed piece. The interrupted write is retried by the picker.
    fn materialize(&self, file: usize) -> io::Result<()> {
        let mut st = self.write();
        st.pending_materialize = Some(file);
        Err(parts_error(io::Error::new(
            io::ErrorKind::Interrupted,
            "materializing a diverted file requires a recheck",
        )))
    }

    /// True if `piece` lies inside one real file (no other file shares it).
    pub(crate) fn interior(layout: &StorageLayout, piece: PieceIndex) -> bool {
        let Some(len) = layout.piece_len(piece) else {
            return true;
        };
        let Some(slices) = layout.slices(piece, 0, len) else {
            return true;
        };
        let mut first = None;
        for s in slices.filter(|s| !s.pad) {
            match first {
                None => first = Some(s.file),
                Some(f) if f == s.file => {}
                Some(_) => return false,
            }
        }
        true
    }
}

/// Storage that reads and writes through [`Selection`]: diverted files go to the parts.
pub(crate) struct SelectiveStorage {
    sel: Arc<Selection>,
}

impl std::fmt::Debug for SelectiveStorage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SelectiveStorage").finish_non_exhaustive()
    }
}

impl SelectiveStorage {
    pub(crate) fn new(sel: Arc<Selection>) -> Self {
        Self { sel }
    }

    /// The slices of `[offset, offset + len)` and whether any of them is diverted.
    fn plan(
        &self,
        st: &State,
        piece: PieceIndex,
        offset: u32,
        len: u32,
    ) -> io::Result<Option<Vec<FileSlice>>> {
        if st.ndiverted == 0 {
            return Ok(None);
        }
        let slices: Vec<FileSlice> = self
            .sel
            .inner
            .layout()
            .slices(piece, offset, len)
            .ok_or_else(out_of_range)?
            .collect();
        let hit = slices.iter().any(|s| !s.pad && st.diverted[s.file]);
        Ok(hit.then_some(slices))
    }
}

fn out_of_range() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, "range outside piece")
}

/// `len` bytes of the concatenation of `blocks` starting at `start`, as slices (no copy).
fn cut(blocks: &[Bytes], mut start: usize, mut len: usize) -> Vec<Bytes> {
    let mut out = Vec::new();
    for b in blocks {
        if len == 0 {
            break;
        }
        if start >= b.len() {
            start -= b.len();
            continue;
        }
        let take = (b.len() - start).min(len);
        out.push(b.slice(start..start + take));
        start = 0;
        len -= take;
    }
    out
}

impl Storage for SelectiveStorage {
    fn layout(&self) -> &StorageLayout {
        self.sel.inner.layout()
    }

    fn write(&self, piece: PieceIndex, offset: u32, blocks: &[Bytes]) -> io::Result<()> {
        let total = blocks
            .iter()
            .try_fold(0u32, |sum, b| sum.checked_add(u32::try_from(b.len()).ok()?))
            .ok_or_else(out_of_range)?;
        loop {
            let st = self.sel.read();
            let Some(slices) = self.plan(&st, piece, offset, total)? else {
                return self
                    .sel
                    .inner
                    .write_with_skipped(piece, offset, blocks, &st.skipped);
            };
            let layout = self.sel.inner.layout();
            // Data for the interior of a skipped file: it belongs in the real file.
            if let Some(s) = slices
                .iter()
                .find(|s| !s.pad && st.diverted[s.file] && Selection::interior(layout, piece))
            {
                let file = s.file;
                drop(st);
                self.sel.materialize(file)?;
                continue;
            }
            let (mut pos, mut run) = (0u32, 0u32);
            for s in &slices {
                if !s.pad && st.diverted[s.file] {
                    if pos > run {
                        let part = cut(blocks, run as usize, (pos - run) as usize);
                        self.sel.inner.write_with_skipped(
                            piece,
                            offset + run,
                            &part,
                            &st.skipped,
                        )?;
                    }
                    let mut at = offset + pos;
                    let part = cut(blocks, pos as usize, s.len as usize);
                    self.sel
                        .with_parts(|p| {
                            for b in &part {
                                p.write(piece.0, at, b)?;
                                at += b.len() as u32;
                            }
                            Ok(())
                        })
                        .map_err(parts_error)?;
                    run = pos + s.len;
                }
                pos += s.len;
            }
            if pos > run {
                let part = cut(blocks, run as usize, (pos - run) as usize);
                self.sel
                    .inner
                    .write_with_skipped(piece, offset + run, &part, &st.skipped)?;
            }
            return Ok(());
        }
    }

    fn read(&self, piece: PieceIndex, offset: u32, len: u32) -> io::Result<Bytes> {
        let st = self.sel.read();
        let Some(slices) = self.plan(&st, piece, offset, len)? else {
            return self.sel.inner.read(piece, offset, len);
        };
        let mut out = BytesMut::zeroed(len as usize);
        let (mut pos, mut run) = (0u32, 0u32);
        let copy_run = |out: &mut BytesMut, from: u32, to: u32| -> io::Result<()> {
            if to > from {
                self.sel.inner.read_into(
                    piece,
                    offset + from,
                    &mut out[from as usize..to as usize],
                )?;
            }
            Ok(())
        };
        for s in &slices {
            if !s.pad && st.diverted[s.file] {
                copy_run(&mut out, run, pos)?;
                let (a, b) = (pos as usize, (pos + s.len) as usize);
                self.sel
                    .with_parts(|p| p.read(piece.0, offset + pos, &mut out[a..b]))
                    .map_err(parts_error)?;
                run = pos + s.len;
            }
            pos += s.len;
        }
        copy_run(&mut out, run, pos)?;
        Ok(out.freeze())
    }

    fn read_blocks(&self, batch: &ReadBatch) -> io::Result<Vec<Bytes>> {
        {
            let st = self.sel.read();
            if st.ndiverted == 0 {
                return self.sel.inner.read_blocks(batch);
            }
        }
        batch
            .blocks()
            .iter()
            .map(|b| self.read(b.piece, b.offset, b.len))
            .collect()
    }

    fn invalidate_piece(&self, piece: PieceIndex) {
        self.sel.inner.invalidate_piece(piece);
    }

    fn read_piece(&self, piece: PieceIndex) -> io::Result<Bytes> {
        let len = self.layout().piece_len(piece).ok_or_else(out_of_range)?;
        self.read(piece, 0, len)
    }

    fn flush(&self) -> io::Result<()> {
        self.sel.inner.flush()?;
        let mut guard = self
            .sel
            .parts
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if let Some(p) = guard.as_mut() {
            p.sync().map_err(parts_error)?;
        }
        Ok(())
    }

    fn create_empty_files(&self) -> io::Result<()> {
        let st = self.sel.read();
        self.sel.inner.create_empty_files_except(&st.skipped)
    }

    fn partial_file_indices(&self) -> Vec<usize> {
        self.sel.inner.partial_file_indices()
    }

    fn publish_verified_files(&self, files: &[usize]) -> io::Result<()> {
        let st = self.sel.read();
        let files: Vec<_> = files
            .iter()
            .copied()
            .filter(|&file| !st.skipped[file] && !st.diverted[file])
            .collect();
        self.sel.inner.publish_verified_files(&files)
    }

    fn prepare_files(&self) -> io::Result<()> {
        let st = self.sel.read();
        self.sel.inner.prepare_files_except(&st.skipped)
    }

    fn verify_file_lengths(&self) -> io::Result<()> {
        #[cfg(test)]
        {
            let key = self
                .sel
                .inner
                .layout()
                .files()
                .first()
                .map(|f| f.path.clone());
            let hold = {
                let mut holds = VERIFY_HOLDS.lock().unwrap_or_else(PoisonError::into_inner);
                holds
                    .iter()
                    .position(|(k, _)| Some(k) == key.as_ref())
                    .map(|i| holds.remove(i).1)
            };
            if let Some(hold) = hold {
                let _ = hold.entered.send(());
                if let Ok(verdict) = hold.verdict.recv() {
                    return verdict;
                }
            }
        }
        let st = self.sel.read();
        self.sel.inner.verify_file_lengths_except(&st.skipped)
    }
}

/// Slots of boundary pieces: piece `p` lives at `slot(p) * piece_length`.
struct Parts {
    piece_length: u64,
    slots: HashMap<u32, u32>,
    backend: Backend,
    /// The first sync failure remains visible until a full recheck and a successful sync.
    writeback_error: Option<io::Error>,
    /// A full recheck discarded the old have/partial state and read the current sidecar.
    revalidated: bool,
    #[cfg(test)]
    fail_sync: Option<io::Error>,
}

enum Backend {
    Memory(Vec<Vec<u8>>),
    Files {
        data: File,
        idx: File,
        data_path: PathBuf,
        idx_path: PathBuf,
    },
}

impl Parts {
    fn open(
        at: Option<&(PathBuf, String)>,
        piece_length: u32,
        piece_count: u32,
    ) -> io::Result<Self> {
        let piece_length = u64::from(piece_length);
        let Some((dir, stem)) = at else {
            return Ok(Self {
                piece_length,
                slots: HashMap::new(),
                backend: Backend::Memory(Vec::new()),
                writeback_error: None,
                revalidated: false,
                #[cfg(test)]
                fail_sync: None,
            });
        };
        fs::create_dir_all(dir)?;
        let data_path = dir.join(format!("{stem}.parts"));
        let idx_path = dir.join(format!("{stem}.idx"));
        let limit = u64::from(piece_count) * 4 + 3; // Allow one torn final entry.
        let mut raw = Vec::new();
        let index = match File::open(&idx_path) {
            Ok(file) if file.metadata()?.len() > limit => None,
            Ok(file) => {
                // Read one extra byte to detect growth after the metadata check.
                file.take(limit + 1).read_to_end(&mut raw)?;
                parts_index::decode(&raw, piece_count)
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => parts_index::decode(&[], piece_count),
            Err(e) => return Err(e),
        };
        let slots = match index {
            Some(index) => {
                if index.valid_len != raw.len() {
                    // Drop the torn entry so future appends stay aligned.
                    OpenOptions::new()
                        .write(true)
                        .open(&idx_path)?
                        .set_len(index.valid_len as u64)?;
                }
                index.slots
            }
            None => {
                // Parts are hash-verified when used, so discarding the store is safe.
                OpenOptions::new().write(true).open(&idx_path)?.set_len(0)?;
                if data_path.exists() {
                    OpenOptions::new()
                        .write(true)
                        .open(&data_path)?
                        .set_len(0)?;
                }
                HashMap::new()
            }
        };
        let idx = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&idx_path)?;
        let data = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(&data_path)?;
        Ok(Self {
            piece_length,
            slots,
            backend: Backend::Files {
                data,
                idx,
                data_path,
                idx_path,
            },
            writeback_error: None,
            revalidated: false,
            #[cfg(test)]
            fail_sync: None,
        })
    }

    fn write(&mut self, piece: u32, offset: u32, bytes: &[u8]) -> io::Result<()> {
        let slot = match self.slots.get(&piece) {
            Some(&s) => s,
            None => {
                let s = self.slots.len() as u32;
                if let Backend::Files { idx, .. } = &mut self.backend {
                    idx.write_all(&piece.to_le_bytes())?;
                }
                self.slots.insert(piece, s);
                s
            }
        };
        match &mut self.backend {
            Backend::Memory(slots) => {
                while slots.len() <= slot as usize {
                    slots.push(Vec::new());
                }
                let buf = &mut slots[slot as usize];
                let end = offset as usize + bytes.len();
                if buf.len() < end {
                    buf.resize(end, 0);
                }
                buf[offset as usize..end].copy_from_slice(bytes);
                Ok(())
            }
            Backend::Files { data, .. } => {
                data.seek(SeekFrom::Start(
                    u64::from(slot) * self.piece_length + u64::from(offset),
                ))?;
                data.write_all(bytes)
            }
        }
    }

    /// `NotFound` if the piece has no slot.
    fn read(&mut self, piece: u32, offset: u32, out: &mut [u8]) -> io::Result<()> {
        let Some(&slot) = self.slots.get(&piece) else {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                "data of a skipped file is not on disk",
            ));
        };
        match &mut self.backend {
            Backend::Memory(slots) => {
                let buf = slots.get(slot as usize).map_or(&[][..], Vec::as_slice);
                let start = offset as usize;
                // Bytes never written read as zeros, like a hole in a file.
                for (i, o) in out.iter_mut().enumerate() {
                    *o = buf.get(start + i).copied().unwrap_or(0);
                }
                Ok(())
            }
            Backend::Files { data, .. } => {
                data.seek(SeekFrom::Start(
                    u64::from(slot) * self.piece_length + u64::from(offset),
                ))?;
                let mut done = 0;
                while done < out.len() {
                    match data.read(&mut out[done..])? {
                        0 => break,
                        n => done += n,
                    }
                }
                out[done..].fill(0);
                Ok(())
            }
        }
    }

    /// Reads a range whose bytes are already trusted. Unlike a partial spill read, EOF and
    /// unwritten memory are errors rather than an invitation to invent zero bytes.
    fn read_exact(&mut self, piece: u32, offset: u32, out: &mut [u8]) -> io::Result<()> {
        let Some(&slot) = self.slots.get(&piece) else {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                "verified data of a skipped file is not on disk",
            ));
        };
        match &mut self.backend {
            Backend::Memory(slots) => {
                let buf = slots.get(slot as usize).map_or(&[][..], Vec::as_slice);
                let start = offset as usize;
                let end = start.checked_add(out.len()).ok_or_else(|| {
                    io::Error::new(io::ErrorKind::InvalidInput, "parts range overflow")
                })?;
                let source = buf.get(start..end).ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "verified data in the parts store is truncated",
                    )
                })?;
                out.copy_from_slice(source);
                Ok(())
            }
            Backend::Files { data, .. } => {
                data.seek(SeekFrom::Start(
                    u64::from(slot) * self.piece_length + u64::from(offset),
                ))?;
                data.read_exact(out)
            }
        }
    }

    fn sync(&mut self) -> io::Result<()> {
        if let Some(error) = self.writeback_error.as_ref()
            && !self.revalidated
        {
            return Err(copy_io_error(error));
        }
        #[cfg(test)]
        let injected = self.fail_sync.take();
        #[cfg(not(test))]
        let injected: Option<io::Error> = None;
        let result = match injected {
            Some(error) => Err(error),
            None => self.sync_files(),
        };
        match result {
            Ok(()) => {
                if self.revalidated {
                    // The full recheck discarded every old verdict. This sync covers the
                    // bytes that replaced them, so the earlier failure no longer applies.
                    self.writeback_error = None;
                }
                self.revalidated = false;
                Ok(())
            }
            Err(error) => {
                if self.writeback_error.is_none() {
                    self.writeback_error = Some(copy_io_error(&error));
                }
                // Keep `revalidated` set after a failed post-recheck sync: the recheck is
                // still valid, and a later real sync may finish the recovery.
                Err(error)
            }
        }
    }

    fn sync_files(&mut self) -> io::Result<()> {
        if let Backend::Files { data, idx, .. } = &mut self.backend {
            data.sync_data()?;
            idx.sync_data()?;
        }
        Ok(())
    }

    fn destroy(self) {
        if let Backend::Files {
            data,
            idx,
            data_path,
            idx_path,
        } = self.backend
        {
            drop((data, idx));
            let _ = fs::remove_file(data_path);
            let _ = fs::remove_file(idx_path);
        }
    }
}

impl crate::session::Shared {
    /// Wraps a torrent's bound storage in the file selection layer.
    pub(crate) fn selective(
        &self,
        info_hash: nt_core::Id20,
        storage: Arc<BoundFileStorage>,
    ) -> (Arc<Selection>, Arc<SelectiveStorage>) {
        let at = self
            .cfg
            .state_dir
            .as_deref()
            .map(|d| (parts_dir(d), info_hash.to_string()));
        let sel = Selection::new(storage, at);
        (Arc::clone(&sel), Arc::new(SelectiveStorage::new(sel)))
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use nt_storage::{LayoutFile, Preallocation};

    fn lf(name: &str, length: u64, pad: bool) -> LayoutFile {
        LayoutFile {
            path: name.into(),
            length,
            pad,
        }
    }

    #[test]
    fn piece_priority_is_the_max_of_overlapping_files() {
        // pieces of 10: a = 0..15, b = 15..30, c = 30..35
        let layout = StorageLayout::new(
            vec![lf("a", 15, false), lf("b", 15, false), lf("c", 5, false)],
            10,
        )
        .unwrap();
        use Priority::{High, Low, Normal, Skip};
        let p = |a, b, c| piece_priorities(&layout, &[a, b, c]);
        assert_eq!(p(Skip, Skip, Skip), vec![Skip; 4]);
        // piece 1 (10..20) is shared by a and b
        assert_eq!(p(Skip, Normal, Skip), vec![Skip, Normal, Normal, Skip]);
        assert_eq!(p(High, Low, Skip), vec![High, High, Low, Skip]);
        assert_eq!(p(Low, Low, High), vec![Low, Low, Low, High]);
    }

    #[test]
    fn padding_only_pieces_stay_normal() {
        let layout = StorageLayout::new(vec![lf("a", 5, false), lf("p", 25, true)], 10).unwrap();
        let p = piece_priorities(&layout, &[Priority::Skip, Priority::Skip]);
        assert_eq!(p, vec![Priority::Skip, Priority::Normal, Priority::Normal]);
    }

    /// Layout: a = 15 bytes, b = 22, c = 8; pieces of 10.
    fn storage(root: &Path, state: Option<&Path>) -> (Arc<Selection>, SelectiveStorage) {
        storage_with_preallocation(root, state, Preallocation::default())
    }

    fn storage_with_preallocation(
        root: &Path,
        state: Option<&Path>,
        mode: Preallocation,
    ) -> (Arc<Selection>, SelectiveStorage) {
        use nt_storage::bound::{BoundFilePool, SaveDirectory};
        let layout = StorageLayout::new(
            vec![lf("a", 15, false), lf("b", 22, false), lf("c", 8, false)],
            10,
        )
        .unwrap();
        let prepared = layout
            .output_path_keys_in(&SaveDirectory::open(root).unwrap())
            .unwrap();
        let pool = Arc::new(BoundFilePool::new(
            8,
            Arc::new(nt_storage::FilePool::new(8)),
        ));
        let inner = Arc::new(BoundFileStorage::new(prepared, pool).with_preallocation(mode));
        let at = state.map(|d| (parts_dir(d), "t".to_owned()));
        let sel = Selection::new(inner, at);
        (Arc::clone(&sel), SelectiveStorage::new(sel))
    }

    /// a = bytes 0..15, b = 15..37, c = 37..45; pieces: 0 = a, 1 = a|b, 2 = b, 3 = b|c, 4 = c.
    fn content() -> Vec<u8> {
        (0..45u8).collect()
    }

    fn write_all(s: &SelectiveStorage, pieces: &[u32]) {
        let all = content();
        for &p in pieces {
            let start = p as usize * 10;
            let end = (start + 10).min(45);
            s.write(
                PieceIndex(p),
                0,
                &[Bytes::copy_from_slice(&all[start..end])],
            )
            .unwrap();
        }
    }

    #[test]
    fn a_diverted_file_is_not_created_and_its_boundaries_round_trip() {
        for state in [false, true] {
            let root = tempfile::tempdir().unwrap();
            let st = tempfile::tempdir().unwrap();
            let (sel, s) = storage(root.path(), state.then(|| st.path()));
            sel.apply(&[false, true, false]).unwrap();
            assert_eq!(sel.diverted(), 1);
            // Boundary pieces 1 and 3 and the neighbours' pieces; b's interior (piece 2) is
            // never written.
            write_all(&s, &[0, 1, 3, 4]);
            assert!(!root.path().join("b").exists());
            assert!(root.path().join("a").exists() && root.path().join("c").exists());
            let all = content();
            for p in [0u32, 1, 3, 4] {
                let start = p as usize * 10;
                let end = (start + 10).min(45);
                assert_eq!(
                    &s.read_piece(PieceIndex(p)).unwrap()[..],
                    &all[start..end],
                    "{p}"
                );
            }
            // A verification range crossing the boundary owns exactly its reserved length.
            let verification = s.read(PieceIndex(1), 3, 5).unwrap().try_into_mut().unwrap();
            assert_eq!(verification.as_ref(), &all[13..18]);
            assert_eq!(verification.capacity(), 5);
            // The interior is simply not there.
            assert!(s.read_piece(PieceIndex(2)).is_err());
            // Skipped files do not count for the length check, wanted ones do.
            s.verify_file_lengths().unwrap();
            // Want b again: the boundary bytes move into the real file.
            sel.apply(&[false, false, false]).unwrap();
            assert_eq!(sel.diverted(), 0);
            write_all(&s, &[2]);
            for p in 0..5u32 {
                let start = p as usize * 10;
                let end = (start + 10).min(45);
                assert_eq!(
                    &s.read_piece(PieceIndex(p)).unwrap()[..],
                    &all[start..end],
                    "{p}"
                );
            }
            assert_eq!(std::fs::read(root.path().join("b")).unwrap(), &all[15..37]);
            s.verify_file_lengths().unwrap();
            if state {
                assert!(!st.path().join("parts").join("t.parts").exists());
            }
        }
    }

    #[test]
    fn an_interior_write_defers_materialize_until_the_verified_merge() {
        let root = tempfile::tempdir().unwrap();
        let (sel, s) = storage(root.path(), None);
        sel.apply(&[false, true, false]).unwrap();
        write_all(&s, &[1, 3]);
        assert!(!root.path().join("b").exists());

        let error = s
            .write(
                PieceIndex(2),
                0,
                &[Bytes::copy_from_slice(&content()[20..30])],
            )
            .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::Interrupted);
        assert!(sel.materialize_pending());
        assert_eq!(sel.diverted(), 1);
        assert!(!root.path().join("b").exists());

        // The actor supplies the pre-drain verified bits. Exact boundary reads succeed here;
        // the following full check is responsible for trusting the changed pieces.
        let mut verified = Bitfield::new(5);
        verified.set(1);
        verified.set(3);
        sel.apply_with_verified(&[false, true, false], &verified)
            .unwrap();
        assert!(!sel.materialize_pending());
        write_all(&s, &[2]); // the picker retries the interrupted interior piece
        assert_eq!(sel.diverted(), 0);
        assert_eq!(
            std::fs::read(root.path().join("b")).unwrap(),
            &content()[15..37]
        );
        assert_eq!(
            &s.read_piece(PieceIndex(1)).unwrap()[..],
            &content()[10..20]
        );
    }

    #[test]
    fn an_existing_file_is_not_diverted_when_skipped() {
        let root = tempfile::tempdir().unwrap();
        let (sel, s) = storage(root.path(), None);
        write_all(&s, &[0, 1, 2, 3, 4]);
        sel.apply(&[false, true, false]).unwrap();
        assert_eq!(sel.diverted(), 0);
        assert_eq!(
            &s.read_piece(PieceIndex(2)).unwrap()[..],
            &content()[20..30]
        );
    }

    #[test]
    fn a_shared_piece_does_not_preallocate_an_existing_skipped_file() {
        for existing in [b"".as_slice(), &content()[15..18]] {
            let root = tempfile::tempdir().unwrap();
            let skipped = root.path().join("b");
            fs::write(&skipped, existing).unwrap();
            let (sel, s) = storage_with_preallocation(root.path(), None, Preallocation::Full);
            sel.apply(&[false, true, false]).unwrap();

            write_all(&s, &[1]);
            assert_eq!(fs::read(&skipped).unwrap(), &content()[15..20]);
            assert_eq!(fs::metadata(root.path().join("a")).unwrap().len(), 15);
            assert_eq!(
                &s.read_piece(PieceIndex(1)).unwrap()[..],
                &content()[10..20]
            );
            // A deliberately short skipped file is flushable; wanting it later restores the
            // ordinary exact-length check (covered by the parent storage regressions).
            s.flush().unwrap();
        }
    }

    #[test]
    fn a_failed_sync_of_merged_files_keeps_the_parts_store() {
        let root = tempfile::tempdir().unwrap();
        let st = tempfile::tempdir().unwrap();
        let (sel, s) = storage(root.path(), Some(st.path()));
        let parts = st.path().join("parts").join("t.parts");
        sel.apply(&[false, true, false]).unwrap();
        write_all(&s, &[0, 1, 3, 4]);
        assert!(parts.exists());
        sel.fail_next_merge_sync(io::Error::other("injected sync failure"));
        // The merge wrote the boundary bytes, but they are not durable: keep the sidecars.
        assert!(sel.apply(&[false, false, false]).is_err());
        assert!(
            parts.exists(),
            "parts deleted before the merged bytes were synced"
        );
        // A retry syncs and only then removes them.
        sel.apply(&[false, false, false]).unwrap();
        assert!(!parts.exists());
        assert_eq!(sel.diverted(), 0);
    }

    #[test]
    fn a_verified_merge_rejects_truncated_parts_instead_of_zero_filling() {
        for state in [false, true] {
            let root = tempfile::tempdir().unwrap();
            let st = tempfile::tempdir().unwrap();
            let (sel, s) = storage(root.path(), state.then(|| st.path()));
            sel.apply(&[false, true, false]).unwrap();
            write_all(&s, &[0, 1, 3, 4]);
            {
                let mut guard = sel.parts.lock().unwrap();
                let parts = guard.as_mut().unwrap();
                match &mut parts.backend {
                    Backend::Memory(slots) => slots[0].truncate(7),
                    Backend::Files { data, .. } => data.set_len(7).unwrap(),
                }
            }
            let mut verified = Bitfield::new(5);
            verified.set(1); // b's first boundary occupies bytes 5..10 of slot zero.
            let error = sel
                .apply_with_verified(&[false, false, false], &verified)
                .unwrap_err();
            assert!(matches!(
                error,
                ApplyError::Parts(ref e) if e.kind() == io::ErrorKind::UnexpectedEof
            ));
            assert!(!root.path().join("b").exists());
            assert_eq!(sel.diverted(), 1);
        }
    }

    #[test]
    fn a_verified_merge_rejects_a_missing_slot_but_a_partial_merge_allows_it() {
        let root = tempfile::tempdir().unwrap();
        let (sel, _s) = storage(root.path(), None);
        sel.apply(&[false, true, false]).unwrap();
        let mut verified = Bitfield::new(5);
        verified.set(1);
        assert!(matches!(
            sel.apply_with_verified(&[false, false, false], &verified),
            Err(ApplyError::Parts(ref e)) if e.kind() == io::ErrorKind::NotFound
        ));
        assert!(!root.path().join("b").exists());

        // The same absent slot is legitimate for an incomplete download. Only the boundary
        // that was actually spilled is merged; no zero-filled remainder is invented. Disable
        // allocation here so Sparse preextension cannot mask the partial merge's exact length.
        let root = tempfile::tempdir().unwrap();
        let (sel, s) = storage_with_preallocation(root.path(), None, Preallocation::None);
        sel.apply(&[false, true, false]).unwrap();
        write_all(&s, &[1]);
        sel.apply(&[false, false, false]).unwrap();
        assert_eq!(fs::read(root.path().join("b")).unwrap(), &content()[15..20]);
        assert_eq!(sel.diverted(), 0);
    }

    #[test]
    fn a_parts_writeback_error_is_sticky_until_revalidated_and_synced() {
        let root = tempfile::tempdir().unwrap();
        let st = tempfile::tempdir().unwrap();
        let (sel, s) = storage(root.path(), Some(st.path()));
        sel.apply(&[false, true, false]).unwrap();
        write_all(&s, &[0, 1, 3, 4]);
        s.flush().unwrap();
        sel.parts.lock().unwrap().as_mut().unwrap().fail_sync =
            Some(io::Error::other("injected parts sync failure"));

        assert!(s.flush().is_err());
        assert!(sel.has_parts_writeback_error());
        // A later successful payload flush and a one-shot sidecar failure must not erase it.
        assert!(s.flush().is_err());
        assert!(sel.has_parts_writeback_error());

        sel.mark_parts_revalidated();
        assert!(
            sel.has_parts_writeback_error(),
            "revalidation alone is not a durability barrier"
        );
        s.flush().unwrap();
        assert!(!sel.has_parts_writeback_error());
    }

    #[test]
    fn priority_bytes_round_trip() {
        for p in [
            Priority::Skip,
            Priority::Low,
            Priority::Normal,
            Priority::High,
        ] {
            assert_eq!(byte_priority(priority_byte(p)), p);
        }
        assert_eq!(byte_priority(2), Priority::Low);
        assert_eq!(byte_priority(6), Priority::High);
    }

    #[test]
    fn cut_slices_across_blocks() {
        let blocks = [Bytes::from_static(b"abc"), Bytes::from_static(b"defg")];
        let joined = |v: Vec<Bytes>| v.concat();
        assert_eq!(joined(cut(&blocks, 1, 4)), b"bcde");
        assert_eq!(joined(cut(&blocks, 3, 4)), b"defg");
        assert_eq!(joined(cut(&blocks, 0, 7)), b"abcdefg");
        assert!(cut(&blocks, 7, 3).is_empty());
    }

    #[test]
    fn memory_parts_round_trip_and_miss() {
        let mut p = Parts::open(None, 16, 16).unwrap();
        let mut buf = [9u8; 4];
        assert_eq!(
            p.read(3, 0, &mut buf).unwrap_err().kind(),
            io::ErrorKind::NotFound
        );
        p.write(3, 2, b"xy").unwrap();
        p.read(3, 0, &mut buf).unwrap();
        assert_eq!(buf, [0, 0, b'x', b'y']);
    }

    #[test]
    fn file_parts_survive_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let at = (dir.path().to_path_buf(), "t".to_owned());
        {
            let mut p = Parts::open(Some(&at), 16, 16).unwrap();
            p.write(7, 4, b"hello").unwrap();
            p.write(2, 0, b"zz").unwrap();
            p.sync().unwrap();
        }
        let mut p = Parts::open(Some(&at), 16, 16).unwrap();
        let mut buf = [0u8; 5];
        p.read(7, 4, &mut buf).unwrap();
        assert_eq!(&buf, b"hello");
        let mut z = [0u8; 2];
        p.read(2, 0, &mut z).unwrap();
        assert_eq!(&z, b"zz");
        p.destroy();
        assert!(!dir.path().join("t.parts").exists());
        assert!(!dir.path().join("t.idx").exists());
    }
    #[test]
    fn a_torn_index_entry_is_dropped_and_later_slots_stay_aligned() {
        let dir = tempfile::tempdir().unwrap();
        let at = (dir.path().to_path_buf(), "t".to_owned());
        {
            let mut p = Parts::open(Some(&at), 16, 16).unwrap();
            p.write(7, 0, b"a").unwrap();
            p.sync().unwrap();
        }
        let idx = dir.path().join("t.idx");
        let mut raw = fs::read(&idx).unwrap();
        raw.extend_from_slice(&[9, 0]); // half of a second entry
        fs::write(&idx, raw).unwrap();
        {
            let mut p = Parts::open(Some(&at), 16, 16).unwrap();
            p.write(9, 0, b"b").unwrap();
            p.sync().unwrap();
        }
        assert_eq!(fs::metadata(&idx).unwrap().len(), 8);
        let mut p = Parts::open(Some(&at), 16, 16).unwrap();
        let (mut a, mut b) = ([0u8; 1], [0u8; 1]);
        p.read(7, 0, &mut a).unwrap();
        p.read(9, 0, &mut b).unwrap();
        assert_eq!((&a, &b), (b"a", b"b"));
    }

    #[test]
    fn oversized_and_out_of_range_indexes_discard_the_parts_store() {
        let dir = tempfile::tempdir().unwrap();
        let at = (dir.path().to_path_buf(), "t".to_owned());
        let idx = dir.path().join("t.idx");
        let data = dir.path().join("t.parts");
        for entries in [&[0u32, 1, 2][..], &[0, u32::MAX]] {
            let raw: Vec<_> = entries
                .iter()
                .flat_map(|piece| piece.to_le_bytes())
                .collect();
            fs::write(&idx, raw).unwrap();
            fs::write(&data, b"stale data").unwrap();

            let mut parts = Parts::open(Some(&at), 16, 2).unwrap();
            assert!(parts.slots.is_empty());
            assert_eq!(fs::metadata(&idx).unwrap().len(), 0);
            assert_eq!(fs::metadata(&data).unwrap().len(), 0);
            parts.write(1, 0, b"new data").unwrap();
            parts.sync().unwrap();
            assert_eq!(fs::read(&idx).unwrap(), 1u32.to_le_bytes());
            assert_eq!(fs::read(&data).unwrap(), b"new data");
        }
    }

    #[test]
    fn a_duplicated_index_entry_discards_the_store_so_slots_never_collide() {
        let dir = tempfile::tempdir().unwrap();
        let at = (dir.path().to_path_buf(), "t".to_owned());
        {
            let mut p = Parts::open(Some(&at), 16, 16).unwrap();
            p.write(7, 0, b"a").unwrap();
            p.write(9, 0, b"b").unwrap();
            p.sync().unwrap();
        }
        let idx = dir.path().join("t.idx");
        let mut raw = fs::read(&idx).unwrap();
        raw.extend_from_slice(&7u32.to_le_bytes()); // duplicate of piece 7
        raw.extend_from_slice(&[0xff; 4]); // garbage piece number
        fs::write(&idx, raw).unwrap();
        let mut p = Parts::open(Some(&at), 16, 16).unwrap();
        let mut buf = [0u8; 1];
        assert_eq!(
            p.read(7, 0, &mut buf).unwrap_err().kind(),
            io::ErrorKind::NotFound
        );
        p.write(1, 0, b"x").unwrap();
        p.write(2, 0, b"y").unwrap();
        p.write(3, 0, b"z").unwrap();
        let mut slots: Vec<u32> = p.slots.values().copied().collect();
        slots.sort_unstable();
        assert_eq!(slots, [0, 1, 2]);
        for (piece, want) in [(1, b"x"), (2, b"y"), (3, b"z")] {
            p.read(piece, 0, &mut buf).unwrap();
            assert_eq!(&buf, want);
        }
    }
}
