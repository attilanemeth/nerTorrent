//! The torrent actor's side of [`TorrentHandle::detail`](crate::TorrentHandle::detail):
//! per-peer rates, peer and file tables, and packed piece states. Trackers are answered by the tracker driver
//! (it owns their state), see `Actor::on_detail`.

use std::borrow::Cow;
use std::sync::atomic::Ordering;
use std::time::Instant;

use nt_core::{Bitfield, PieceIndex};
use tokio::sync::oneshot;

use super::addrbook::Source;
use super::{Actor, PeerEntry, PieceState};
use crate::detail::{
    DetailInclude, FileDetail, MAX_DETAIL_PEERS, PeerDetail, PeerSource, PeerTransport, PieceMap,
    TorrentDetailData, TrackerDetail, TrackerState, client_from_peer_id,
};
use crate::file_table::{Coverage, FileTable, FileTableRequest};
use crate::peer::PeerCounters;
use crate::select;
use crate::transport::TransportKind;
use crate::{FilePriorityError, FileStatus};

/// Smoothed byte rates of one peer, advanced once per actor tick.
#[derive(Debug)]
pub(super) struct PeerRate {
    last: Instant,
    down_total: u64,
    up_total: u64,
    /// The last actor tick that observed received payload.
    pub(super) last_download: Option<Instant>,
    pub(super) down: u64,
    pub(super) up: u64,
}

impl PeerRate {
    pub(super) fn new(now: Instant) -> Self {
        Self {
            last: now,
            down_total: 0,
            up_total: 0,
            last_download: None,
            down: 0,
            up: 0,
        }
    }

    /// Folds the counters' growth since the last call into the rates: an average with the
    /// previous rate (half-life of one tick), so a burst fades within a few seconds.
    pub(super) fn advance(&mut self, now: Instant, counters: &PeerCounters) {
        let secs = now.duration_since(self.last).as_secs_f64();
        if secs < 0.25 {
            return;
        }
        self.last = now;
        let (down, up) = (
            counters.down.load(Ordering::Relaxed),
            counters.up.load(Ordering::Relaxed),
        );
        let inst = |delta: u64| (delta as f64 / secs) as u64;
        if down > self.down_total {
            self.last_download = Some(now);
        }
        self.down = (self.down / 2).saturating_add(inst(down.saturating_sub(self.down_total)) / 2);
        self.up = (self.up / 2).saturating_add(inst(up.saturating_sub(self.up_total)) / 2);
        self.down_total = down;
        self.up_total = up;
    }
}

fn source_of(s: Source) -> PeerSource {
    match s {
        Source::Tracker(_) => PeerSource::Tracker,
        Source::Dht => PeerSource::Dht,
        Source::Pex => PeerSource::Pex,
        Source::Manual | Source::Magnet => PeerSource::Manual,
        Source::Incoming => PeerSource::Incoming,
        Source::Lsd => PeerSource::Lsd,
    }
}

impl Actor {
    /// Advances every connected peer's rates (once per tick).
    pub(super) fn update_peer_rates(&mut self, now: Instant) {
        for p in self.peers.values_mut().filter(|p| p.connected) {
            p.rate.advance(now, &p.counters);
        }
    }

    /// Answers a detail request. The tracker table lives in the driver, so when it is asked
    /// for the answer is completed on a task and the actor does not wait.
    pub(super) fn on_detail(
        &mut self,
        include: DetailInclude,
        max_files: usize,
        reply: oneshot::Sender<(TorrentDetailData, usize)>,
    ) {
        if reply.is_closed() {
            return;
        }
        let mut data = TorrentDetailData::default();
        if include.peers {
            let (peers, total) = self.peer_details();
            data.peers = peers;
            data.peers_total = total;
        }
        let files_total = if include.files {
            let (files, total) = self.file_details(max_files);
            data.files = files;
            total
        } else {
            0
        };
        if include.pieces && self.meta.is_some() {
            let piece_count = self.picker.num_pieces();
            if piece_count <= nt_metainfo::MAX_PIECES {
                data.pieces = Some(PieceMap {
                    piece_count,
                    packed: self
                        .picker
                        .packed_piece_states(self.stream.as_ref().map(super::Streaming::scheduler)),
                });
            }
        }
        if !include.trackers {
            let _ = reply.send((data, files_total));
            return;
        }
        let configured = self.trackers.clone();
        let id = self.ctx.info_hash;
        let driver = self.network.as_ref().and_then(|n| n.trackers.clone());
        tokio::spawn(async move {
            let live = match &driver {
                // The driver answers at once; the bound only keeps a stalled one from
                // pinning this task.
                Some(d) => tokio::time::timeout(std::time::Duration::from_secs(5), d.query(id))
                    .await
                    .unwrap_or_default(),
                None => Vec::new(),
            };
            let mut live: std::collections::HashMap<_, _> =
                live.into_iter().map(|row| (row.url.clone(), row)).collect();
            data.trackers = configured_trackers(&configured, driver.is_some());
            for row in &mut data.trackers {
                if live.is_empty() {
                    break;
                }
                if let Ok(mut url) = url::Url::parse(&row.url) {
                    url.set_fragment(None);
                    if let Some(mut status) = live.remove(url.as_str()) {
                        status.url = std::mem::take(&mut row.url);
                        status.tier = row.tier;
                        *row = status;
                    }
                }
            }
            let _ = reply.send((data, files_total));
        });
    }

    fn peer_details(&self) -> (Vec<PeerDetail>, usize) {
        let endgame = self.state == crate::TorrentState::Downloading && self.picker.is_endgame();
        let mut rows: Vec<PeerDetail> = self
            .peers
            .iter()
            .filter(|(_, p)| p.connected && !p.closing)
            .map(|(&key, p)| self.peer_detail(key, p, endgame))
            .collect();
        let total = rows.len();
        rows.sort_by_key(|r| std::cmp::Reverse(r.down_rate.saturating_add(r.up_rate)));
        rows.truncate(MAX_DETAIL_PEERS);
        (rows, total)
    }

    fn peer_detail(&self, key: u32, p: &PeerEntry, endgame: bool) -> PeerDetail {
        let pieces = u64::from(self.ctx.num_pieces);
        let progress_ppm = (pieces > 0).then(|| {
            let have = if p.seed {
                pieces
            } else {
                u64::from(p.bitfield.count_ones())
            };
            (have * 1_000_000 / pieces).min(1_000_000) as u32
        });
        PeerDetail {
            addr: p.addr,
            client: p
                .client
                .clone()
                .or_else(|| p.peer_id.as_ref().and_then(client_from_peer_id)),
            outgoing: p.outgoing,
            am_choking: !p.unchoked,
            am_interested: p.am_interested,
            peer_choking: !p.remote_unchoked,
            peer_interested: p.peer_interested,
            snubbed: p.snubbed,
            seed: p.has_every_piece(),
            optimistic: self.choker.is_optimistic(crate::choker::PeerId(key)),
            endgame: endgame && p.outstanding.load(Ordering::Relaxed) > 0,
            upload_only: p.upload_only,
            encrypted: p.encrypted,
            transport: match p.transport {
                TransportKind::Tcp => PeerTransport::Tcp,
                TransportKind::Utp => PeerTransport::Utp,
            },
            source: if p.holepunched {
                PeerSource::Holepunch
            } else {
                source_of(p.source)
            },
            holepunched: p.holepunched,
            down_rate: p.rate.down,
            up_rate: p.rate.up,
            progress_ppm,
        }
    }

    pub(super) fn file_table(&self, mut request: FileTableRequest) -> FileTable {
        let Some(meta) = self.meta.as_ref() else {
            return FileTable::default();
        };
        let v2_only = crate::v2::is_v2_only(meta);
        let mut v2_priorities = self
            .ctx
            .storage
            .layout()
            .files()
            .iter()
            .zip(&self.file_prio)
            .filter(|(file, _)| !select::is_v2_layout_padding(file))
            .map(|(_, priority)| *priority);
        let have = self.picker.we_have();
        request.completed_bytes &=
            !have.none() || !self.pieces.is_empty() || !self.restored_partial.is_empty();
        FileTable::sample(
            meta,
            request,
            |index| {
                if v2_only {
                    v2_priorities.next()
                } else {
                    self.file_prio.get(index).copied()
                }
                .unwrap_or_default()
            },
            have.is_full(),
            |piece| self.file_coverage(piece),
        )
    }

    fn file_coverage(&self, piece: PieceIndex) -> Coverage<'_> {
        if self.picker.have(piece) {
            return Coverage::Full;
        }
        match self.pieces.get(&piece.0) {
            Some(
                PieceState::Hashing { .. }
                | PieceState::Writing
                | PieceState::VerifyWriting {
                    senders: Some(_), ..
                },
            ) => Coverage::Full,
            Some(PieceState::Spill(spill)) if spill.draining || spill.failed => Coverage::Missing,
            Some(PieceState::Spill(spill)) if spill.complete => Coverage::Full,
            Some(PieceState::Mem(_) | PieceState::Spill(_)) => self
                .picker
                .partial_blocks(piece)
                .map_or(Coverage::Missing, |bits| Coverage::Blocks(Cow::Owned(bits))),
            _ => self
                .restored_partial
                .get(&piece)
                .map_or(Coverage::Missing, |bits| {
                    Coverage::Blocks(Cow::Borrowed(bits))
                }),
        }
    }

    pub(super) fn file_status(
        &mut self,
        indices: &[usize],
    ) -> Result<Vec<FileStatus>, FilePriorityError> {
        let meta = self.meta.as_ref().ok_or(FilePriorityError::NoMetadata)?;
        if indices.is_empty() {
            return Ok(Vec::new());
        }
        let layout = self.ctx.storage.layout();
        let map = if crate::v2::is_v2_only(meta) {
            Some(
                self.file_status_layout
                    .get_or_insert_with(|| select::meta_to_layout(meta, layout)),
            )
        } else {
            None
        };
        let have = self.picker.we_have();
        let (pl, total) = (u64::from(self.ctx.piece_length), layout.total_length());
        indices
            .iter()
            .map(|&index| {
                let file = meta
                    .files
                    .get(index)
                    .filter(|file| !file.pad && !file.is_symlink())
                    .ok_or(FilePriorityError::BadIndex)?;
                let layout_index = match &map {
                    Some(map) => *map.get(index).ok_or(FilePriorityError::BadIndex)?,
                    None => index,
                };
                Ok(FileStatus {
                    size: file.length,
                    downloaded: covered(have, pl, total, file.offset, file.end()),
                    priority: self
                        .file_prio
                        .get(layout_index)
                        .copied()
                        .unwrap_or_default(),
                })
            })
            .collect()
    }

    fn file_details(&self, max_files: usize) -> (Vec<FileDetail>, usize) {
        let Some(meta) = self.meta.as_ref() else {
            return (Vec::new(), 0);
        };
        let layout = self.ctx.storage.layout();
        let v2_only = crate::v2::is_v2_only(meta);
        let have = self.picker.we_have();
        // The layout includes v2 alignment gaps in its length, just like file offsets.
        let (pl, total) = (u64::from(self.ctx.piece_length), layout.total_length());
        let mut files = layout
            .files()
            .iter()
            .enumerate()
            .scan(0, |offset, (l, f)| {
                let start = *offset;
                *offset += f.length;
                Some((l, f, start))
            })
            .filter(|(_, f, _)| !v2_only || !select::is_v2_layout_padding(f))
            .enumerate()
            .filter(|(_, (_, f, _))| !f.pad);
        let rows: Vec<_> = files
            .by_ref()
            .take(max_files)
            .filter_map(|(m, (l, f, start))| {
                Some(FileDetail {
                    index: u32::try_from(m).ok()?,
                    path: f
                        .path
                        .components()
                        .map(|c| c.as_os_str().to_string_lossy())
                        .collect::<Vec<_>>()
                        .join("/"),
                    size: f.length,
                    downloaded: covered(have, pl, total, start, start + f.length),
                    priority: self.file_prio.get(l).copied().unwrap_or_default(),
                })
            })
            .collect();
        let files_total = rows.len() + files.count();
        (rows, files_total)
    }
}

/// Bytes of `start..end` that lie in pieces of `have`.
fn covered(have: &Bitfield, pl: u64, total: u64, start: u64, end: u64) -> u64 {
    if end <= start || pl == 0 || have.none() {
        return 0;
    }
    if have.is_full() {
        return end
            .min(total)
            .min(pl * u64::from(have.len()))
            .saturating_sub(start);
    }
    let (first, last) = (start / pl, end.div_ceil(pl));
    let mut sum = 0;
    for piece in first..last {
        let Ok(i) = u32::try_from(piece) else { break };
        if have.get(i) {
            let (a, b) = (piece * pl, ((piece + 1) * pl).min(total));
            sum += b.min(end).saturating_sub(a.max(start));
        }
    }
    sum
}

/// The trackers of the torrent as configured, for when the driver has no state for them
/// (trackers disabled, or the torrent is not registered).
fn configured_trackers(tiers: &[Vec<String>], driver: bool) -> Vec<TrackerDetail> {
    tiers
        .iter()
        .enumerate()
        .flat_map(|(tier, urls)| urls.iter().map(move |u| (tier, u)))
        .map(|(tier, url)| TrackerDetail {
            url: url.clone(),
            tier: u32::try_from(tier).unwrap_or(u32::MAX),
            state: if driver {
                TrackerState::NotContacted
            } else {
                TrackerState::Disabled
            },
            last_error: None,
            seeders: None,
            leechers: None,
            downloaded: None,
            next_announce_in: None,
            last_announce_ago: None,
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn covered_counts_bytes_of_verified_pieces_only() {
        // 4 pieces of 10 bytes, the last one short (total 35); pieces 0 and 3 verified.
        let mut have = Bitfield::new(4);
        have.set(0);
        have.set(3);
        assert_eq!(covered(&have, 10, 35, 0, 35), 15);
        // A file inside piece 0 and 1: only the part in piece 0 counts.
        assert_eq!(covered(&have, 10, 35, 4, 14), 6);
        // A file in the short last piece.
        assert_eq!(covered(&have, 10, 35, 31, 35), 4);
        assert_eq!(covered(&have, 10, 35, 12, 12), 0);
    }

    #[test]
    fn rates_follow_the_counters_and_fade() {
        let t0 = Instant::now();
        let c = PeerCounters::default();
        let mut r = PeerRate::new(t0);
        c.down.fetch_add(1000, Ordering::Relaxed);
        r.advance(t0 + std::time::Duration::from_secs(1), &c);
        assert_eq!(r.down, 500);
        r.advance(t0 + std::time::Duration::from_secs(2), &c);
        assert_eq!(r.down, 250);
        assert_eq!(r.up, 0);
        // Too soon after the last sample: unchanged.
        c.up.fetch_add(10, Ordering::Relaxed);
        r.advance(t0 + std::time::Duration::from_millis(2100), &c);
        assert_eq!(r.up, 0);
    }
}
