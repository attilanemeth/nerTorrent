//! The torrent selector of Transmission's torrent methods.
//!
//! `ids` takes precedence over its alias `id`. A selector may be a number (`TorrentId.0`),
//! a hash string, an array of those, or the string `"recently-active"`. Omitting both keys
//! selects all torrents (see `docs/DAEMON.md` §5).

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use nt_api::TorrentId;
use nt_api::snapshot::{Snapshot, TorrentRow, TorrentState};
use serde_json::{Map, Value};

/// What the caller asked for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Ids {
    /// Neither `ids` nor `id` was supplied.
    All,
    /// `"recently-active"`: torrents whose row changed in the last 60 s.
    RecentlyActive,
    /// Specific torrents. An empty list matches nothing.
    List(Vec<IdRef>),
}

/// One entry of an `ids` list.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum IdRef {
    /// A numeric id.
    Id(TorrentId),
    /// A lowercase hex info hash, 40 characters. A 64-character v2 hash is cut to its first
    /// 40 characters, the wire id BEP 52 trackers use.
    Hash(String),
}

/// Parses the torrent selector from `arguments`, preferring `ids` over `id`.
///
/// # Errors
/// `"invalid ids"` for a negative or fractional number, a string that is neither a hash nor
/// `"recently-active"`, `"recently-active"` inside an array, or any other JSON type.
pub fn parse(arguments: &Value) -> Result<Ids, String> {
    arguments.as_object().map_or(Ok(Ids::All), parse_args)
}

pub(super) fn parse_args(args: &Map<String, Value>) -> Result<Ids, String> {
    match args.get("ids").or_else(|| args.get("id")) {
        None => Ok(Ids::All),
        Some(Value::String(s)) if s == "recently-active" => Ok(Ids::RecentlyActive),
        Some(Value::Array(items)) if items.len() > MAX_IDS => Err(invalid()),
        Some(Value::Array(items)) => items
            .iter()
            .map(parse_ref)
            .collect::<Result<Vec<_>, _>>()
            .map(Ids::List),
        Some(single) => parse_ref(single).map(|r| Ids::List(vec![r])),
    }
}

fn parse_ref(value: &Value) -> Result<IdRef, String> {
    match value {
        Value::Number(n) => n
            .as_u64()
            .map(|id| IdRef::Id(TorrentId(id)))
            .ok_or_else(invalid),
        Value::String(s) => parse_hash(s).map(IdRef::Hash).ok_or_else(invalid),
        _ => Err(invalid()),
    }
}

/// Bound on explicit selector lists and resolved mutations, matching the engine library limit.
pub(super) const MAX_IDS: usize = 100_000;
const RECENT_WINDOW: Duration = Duration::from_secs(60);
const MAX_RECENT_REMOVALS: usize = 1024;

fn invalid() -> String {
    "invalid ids".to_owned()
}

/// Lowercases a 40 (v1) or 64 (v2) hex-character hash to the 40-character form.
fn parse_hash(s: &str) -> Option<String> {
    let s = s.trim();
    if !matches!(s.len(), 40 | 64) || !s.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    Some(s[..40].to_ascii_lowercase())
}

/// Identity from an ordered, post-add detail sample.
#[derive(Debug)]
pub(super) struct Identity {
    pub id: TorrentId,
    pub name: String,
    pub hash: String,
}

impl Identity {
    pub fn from_detail(detail: &nt_engine::TorrentDetail) -> Option<Self> {
        let hash = detail
            .info_hash_v1
            .as_deref()
            .or(detail.info_hash_v2.as_deref())?;
        Some(Self {
            id: detail.id,
            name: detail.name.clone(),
            hash: parse_hash(hash)?,
        })
    }

    pub fn from_row(row: &TorrentRow) -> Self {
        Self {
            id: row.id,
            name: row.name.clone(),
            hash: row.info_hash.to_ascii_lowercase(),
        }
    }
}

/// Info hash (40 lowercase hex) to torrent id, including additions awaiting publication.
#[derive(Debug)]
pub struct HashIndex {
    by_hash: HashMap<String, TorrentId>,
}

impl HashIndex {
    pub(super) fn rebuild(snapshot: &Snapshot, pending: &mut HashMap<TorrentId, Identity>) -> Self {
        pending.retain(|id, _| !snapshot.torrents.contains_key(id));
        let mut by_hash = HashMap::with_capacity(snapshot.torrents.len() + pending.len());
        by_hash.extend(pending.values().map(|entry| (entry.hash.clone(), entry.id)));
        by_hash.extend(snapshot.torrents.values().filter_map(|torrent| {
            parse_hash(&torrent.row.info_hash).map(|hash| (hash, torrent.row.id))
        }));
        Self { by_hash }
    }

    /// Looks up a v1 or v2 hash case-insensitively.
    #[must_use]
    pub fn get(&self, hash: &str) -> Option<TorrentId> {
        self.by_hash.get(&parse_hash(hash)?).copied()
    }
}

/// Keeps the last observed change per row and a bounded history of removals.
#[derive(Debug, Default)]
pub(super) struct Activity {
    previous: Option<Arc<Snapshot>>,
    changed: HashMap<TorrentId, Instant>,
    removed: VecDeque<(TorrentId, Instant)>,
    start_dates: HashMap<TorrentId, i64>,
}

pub(super) fn unix_seconds() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |time| i64::try_from(time.as_secs()).unwrap_or(i64::MAX))
}

fn running(row: &TorrentRow) -> bool {
    matches!(
        row.state,
        TorrentState::Downloading | TorrentState::Seeding | TorrentState::FetchingMetadata
    )
}

impl Activity {
    pub fn observe(&mut self, snapshot: &Arc<Snapshot>, now: Instant) {
        self.observe_at(snapshot, now, unix_seconds());
    }

    fn observe_at(&mut self, snapshot: &Arc<Snapshot>, now: Instant, wall_time: i64) {
        while self
            .removed
            .front()
            .is_some_and(|(_, removed)| now.duration_since(*removed) >= RECENT_WINDOW)
        {
            self.removed.pop_front();
        }
        if self
            .previous
            .as_ref()
            .is_some_and(|old| old.version == snapshot.version)
        {
            return;
        }
        self.changed
            .retain(|id, _| snapshot.torrents.contains_key(id));
        self.start_dates
            .retain(|id, _| snapshot.torrents.contains_key(id));
        for (id, torrent) in &snapshot.torrents {
            let previous = self.previous.as_ref().and_then(|old| old.torrents.get(id));
            if previous.is_none_or(|old| old.row != torrent.row) {
                self.changed.insert(*id, now);
            }
            if running(&torrent.row) && previous.is_none_or(|old| !running(&old.row)) {
                self.start_dates.insert(*id, wall_time);
            }
        }
        self.previous = Some(Arc::clone(snapshot));
    }

    fn recent(&self, id: TorrentId, now: Instant) -> bool {
        self.changed
            .get(&id)
            .is_some_and(|changed| now.duration_since(*changed) < RECENT_WINDOW)
    }

    pub fn record_removal(&mut self, id: TorrentId, removed_at: Instant) {
        self.changed.remove(&id);
        self.start_dates.remove(&id);
        // Concurrent confirmations can reach the actor out of order.
        let index = self
            .removed
            .partition_point(|(_, earlier)| *earlier <= removed_at);
        if self.removed.len() == MAX_RECENT_REMOVALS {
            if index == 0 {
                return;
            }
            self.removed.pop_front();
            self.removed.insert(index - 1, (id, removed_at));
        } else {
            self.removed.insert(index, (id, removed_at));
        }
    }

    pub fn removed_ids(&self) -> impl Iterator<Item = u64> + '_ {
        self.removed.iter().map(|(id, _)| id.0)
    }

    pub fn start_date(&self, id: TorrentId) -> i64 {
        self.start_dates.get(&id).copied().unwrap_or_default()
    }
}

/// Resolves known ids in request order without duplicates.
pub(super) fn resolve(
    ids: &Ids,
    snapshot: &Snapshot,
    index: &HashIndex,
    pending: &HashMap<TorrentId, Identity>,
    activity: &Activity,
    now: Instant,
) -> Vec<TorrentId> {
    let matching = matching(ids, snapshot, index, pending, activity, now);
    if matches!(ids, Ids::All) {
        let mut selected = Vec::with_capacity(snapshot.torrents.len() + pending.len());
        selected.extend(matching);
        selected
    } else {
        matching.collect()
    }
}

pub(super) fn resolve_set(
    ids: &Ids,
    snapshot: &Snapshot,
    index: &HashIndex,
    pending: &HashMap<TorrentId, Identity>,
    activity: &Activity,
    now: Instant,
    limit: usize,
) -> Result<Vec<TorrentId>, String> {
    let candidates = match ids {
        Ids::List(refs) => refs.len(),
        Ids::All | Ids::RecentlyActive => snapshot.torrents.len() + pending.len(),
    };
    let mut selected = Vec::with_capacity(candidates.min(limit));
    for id in matching(ids, snapshot, index, pending, activity, now) {
        if selected.len() == limit {
            return Err(invalid());
        }
        selected.push(id);
    }
    Ok(selected)
}

fn matching<'a>(
    ids: &'a Ids,
    snapshot: &'a Snapshot,
    index: &'a HashIndex,
    pending: &'a HashMap<TorrentId, Identity>,
    activity: &'a Activity,
    now: Instant,
) -> impl Iterator<Item = TorrentId> + 'a {
    let (library, refs) = match ids {
        Ids::List(refs) => (None, refs.as_slice()),
        Ids::All | Ids::RecentlyActive => {
            let recent_only = matches!(ids, Ids::RecentlyActive);
            let library = snapshot
                .torrents
                .keys()
                .copied()
                .filter(move |&id| !recent_only || activity.recent(id, now))
                .chain(pending.keys().copied());
            (Some(library), &[][..])
        }
    };
    let mut seen = HashSet::new();
    library.into_iter().flatten().chain(
        refs.iter()
            .filter_map(move |r| match r {
                IdRef::Id(id) => {
                    (snapshot.torrents.contains_key(id) || pending.contains_key(id)).then_some(*id)
                }
                IdRef::Hash(hash) => index.get(hash),
            })
            .filter(move |id| seen.insert(*id)),
    )
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use nt_api::snapshot::{TorrentRow, TorrentSnapshot, TorrentState};
    use serde_json::json;

    use super::*;

    const H1: &str = "0123456789abcdef0123456789abcdef01234567";

    fn args(ids: Value) -> Value {
        json!({ "ids": ids })
    }

    #[test]
    fn absent_selector_means_all() {
        assert_eq!(parse(&json!({})), Ok(Ids::All));
        assert_eq!(parse(&json!(null)), Ok(Ids::All));
    }

    #[test]
    fn number_hash_and_arrays() {
        for key in ["ids", "id"] {
            assert_eq!(
                parse(&json!({(key): 7})),
                Ok(Ids::List(vec![IdRef::Id(TorrentId(7))]))
            );
            assert_eq!(
                parse(&json!({(key): H1})),
                Ok(Ids::List(vec![IdRef::Hash(H1.into())]))
            );
            assert_eq!(
                parse(&json!({(key): [1, H1.to_uppercase(), 2]})),
                Ok(Ids::List(vec![
                    IdRef::Id(TorrentId(1)),
                    IdRef::Hash(H1.into()),
                    IdRef::Id(TorrentId(2)),
                ]))
            );
            assert_eq!(parse(&json!({(key): []})), Ok(Ids::List(vec![])));
        }
    }

    #[test]
    fn ids_takes_precedence_by_presence() {
        assert_eq!(
            parse(&json!({"ids": H1, "id": 7})),
            Ok(Ids::List(vec![IdRef::Hash(H1.into())]))
        );
        assert_eq!(parse(&json!({"ids": [], "id": 7})), Ok(Ids::List(vec![])));
        assert_eq!(parse(&json!({"ids": null, "id": 7})), Err(invalid()));
    }

    #[test]
    fn recently_active() {
        assert_eq!(
            parse(&args(json!("recently-active"))),
            Ok(Ids::RecentlyActive)
        );
        assert!(parse(&args(json!(["recently-active"]))).is_err());
    }

    #[test]
    fn v2_hash_is_cut_to_the_wire_id() {
        let v2 = format!("{H1}89abcdef0123456789abcdef");
        assert_eq!(v2.len(), 64);
        assert_eq!(
            parse(&args(json!(v2))),
            Ok(Ids::List(vec![IdRef::Hash(H1.into())]))
        );
    }

    #[test]
    fn bad_values_are_rejected() {
        for bad in [
            json!(null),
            json!(-1),
            json!(1.5),
            json!("nonsense"),
            json!("0123"),
            json!(format!("{}g", &H1[..39])),
            json!(true),
            json!({"a": 1}),
            json!([1, "x"]),
        ] {
            for key in ["ids", "id"] {
                assert_eq!(
                    parse(&json!({(key): bad})),
                    Err("invalid ids".into()),
                    "{key}: {bad}"
                );
            }
        }
    }

    fn snapshot_with(ids: &[u64]) -> Snapshot {
        let mut s = Snapshot::default();
        for &n in ids {
            let id = TorrentId(n);
            s.torrents.insert(
                id,
                TorrentSnapshot::new(TorrentRow::new(
                    id,
                    format!("t{n}"),
                    PathBuf::from("/d"),
                    TorrentState::Paused,
                )),
            );
        }
        s
    }

    const H2: &str = "ffffffffffffffffffffffffffffffffffffffff";

    #[test]
    fn mutation_limit_counts_only_distinct_resolved_ids() {
        let snapshot = Arc::new(snapshot_with(&[1, 2]));
        let mut pending = HashMap::from([(
            TorrentId(3),
            Identity {
                id: TorrentId(3),
                name: "pending".into(),
                hash: H2.into(),
            },
        )]);
        let index = HashIndex::rebuild(&snapshot, &mut pending);
        let mut activity = Activity::default();
        let now = Instant::now();
        activity.observe(&snapshot, now);
        let resolve = |selector: &Ids, limit| {
            resolve_set(selector, &snapshot, &index, &pending, &activity, now, limit)
        };
        let list = parse(&args(json!([H2, 42, 3, 1, 1, H1]))).unwrap();
        let selected = resolve(&list, 2).unwrap();
        assert_eq!(selected, [TorrentId(3), TorrentId(1)]);
        assert_eq!(selected.capacity(), 2);
        assert_eq!(resolve(&list, 1), Err(invalid()));
        for selector in [Ids::All, Ids::RecentlyActive] {
            assert_eq!(resolve(&selector, 2), Err(invalid()));
            assert_eq!(
                resolve(&selector, 3).unwrap(),
                [TorrentId(1), TorrentId(2), TorrentId(3)],
            );
        }
    }

    #[test]
    fn rebuild_merges_pending_and_resolution_skips_unknown_and_deduplicates() {
        let mut snap = snapshot_with(&[1, 2]);
        let row = &mut snap.torrents.get_mut(&TorrentId(2)).expect("row").row;
        row.info_hash = H1.to_ascii_uppercase();
        let mut pending = HashMap::from([
            (
                TorrentId(2),
                Identity {
                    id: TorrentId(2),
                    name: "published".into(),
                    hash: H1.into(),
                },
            ),
            (
                TorrentId(3),
                Identity {
                    id: TorrentId(3),
                    name: "pending".into(),
                    hash: H2.into(),
                },
            ),
        ]);
        let index = HashIndex::rebuild(&snap, &mut pending);
        assert!(!pending.contains_key(&TorrentId(2)));
        assert_eq!(index.get(&H1.to_ascii_uppercase()), Some(TorrentId(2)));
        let list = Ids::List(vec![
            IdRef::Hash(H2.into()),
            IdRef::Hash(H1.into()),
            IdRef::Id(TorrentId(3)),
            IdRef::Id(TorrentId(42)),
            IdRef::Hash("0000000000000000000000000000000000000000".into()),
        ]);
        let activity = Activity::default();
        let now = Instant::now();
        assert_eq!(
            resolve(&list, &snap, &index, &pending, &activity, now),
            vec![TorrentId(3), TorrentId(2)]
        );
        assert_eq!(
            resolve(&Ids::All, &snap, &index, &pending, &activity, now),
            vec![TorrentId(1), TorrentId(2), TorrentId(3)]
        );
        assert!(resolve(&Ids::List(vec![]), &snap, &index, &pending, &activity, now).is_empty());
    }

    #[test]
    fn recently_active_expires_unchanged_rows_and_tracks_updates() {
        let mut activity = Activity::default();
        let now = Instant::now();
        let first = Arc::new(snapshot_with(&[1, 2]));
        activity.observe(&first, now);
        let mut second = (*first).clone();
        second.version += 1;
        second
            .torrents
            .get_mut(&TorrentId(2))
            .expect("row")
            .row
            .state = TorrentState::Downloading;
        activity.observe(&Arc::new(second), now + Duration::from_secs(59));
        let later = now + Duration::from_secs(60);
        assert!(!activity.recent(TorrentId(1), later));
        assert!(activity.recent(TorrentId(2), later));
    }

    #[test]
    fn start_dates_follow_running_transitions_not_polling_or_label_changes() {
        let id = TorrentId(1);
        let now = Instant::now();
        let mut sample = snapshot_with(&[1]);
        let mut activity = Activity::default();
        activity.observe_at(&Arc::new(sample.clone()), now, 100);
        assert_eq!(activity.start_date(id), 0);
        for (time, state, expected_start) in [
            (101, TorrentState::FetchingMetadata, 101),
            (102, TorrentState::Downloading, 101),
            (103, TorrentState::Downloading, 101),
            (104, TorrentState::Seeding, 101),
            (105, TorrentState::Paused, 101),
            (106, TorrentState::Checking, 101),
            (107, TorrentState::Downloading, 107),
        ] {
            sample.version += 1;
            let row = &mut sample.torrents.get_mut(&id).expect("row").row;
            row.state = state;
            row.labels = vec![time.to_string()];
            activity.observe_at(&Arc::new(sample.clone()), now, time);
            assert_eq!(activity.start_date(id), expected_start);
        }
        activity.record_removal(id, now);
        assert_eq!(activity.start_date(id), 0);
    }

    #[test]
    fn recently_removed_evicts_the_oldest_id_at_capacity() {
        let mut activity = Activity::default();
        let now = Instant::now();
        let ids: Vec<_> = (1..=MAX_RECENT_REMOVALS as u64 + 1).collect();
        for &id in &ids {
            activity.record_removal(TorrentId(id), now + Duration::from_secs(id));
        }
        // An older confirmation that arrives late cannot evict a newer removal.
        activity.record_removal(TorrentId(0), now);
        assert_eq!(activity.removed_ids().collect::<Vec<_>>(), ids[1..]);
    }

    #[test]
    fn recently_active_ignores_status_only_versions_and_counts_a_minute_rollover() {
        let now = Instant::now();
        let id = TorrentId(1);
        for status_first in [false, true] {
            let mut activity = Activity::default();
            let mut sample = snapshot_with(&[1, 2]);
            sample.torrents.get_mut(&id).expect("row").row.state = TorrentState::Seeding;
            activity.observe(&Arc::new(sample.clone()), now);
            let before_expiry = now + Duration::from_secs(59);
            let at_expiry = now + Duration::from_secs(60);
            for (rollover, time) in [(!status_first, before_expiry), (status_first, at_expiry)] {
                sample.version += 1;
                if rollover {
                    sample.torrents.get_mut(&id).expect("row").row.seeding_secs = 60;
                }
                activity.observe(&Arc::new(sample.clone()), time);
                assert!(activity.recent(id, time));
                assert_eq!(activity.recent(TorrentId(2), time), time == before_expiry);
            }
            let rollover = if status_first {
                at_expiry
            } else {
                before_expiry
            };
            assert_eq!(activity.changed[&id], rollover);
            assert_eq!(activity.changed[&TorrentId(2)], now);
        }
    }
}

#[cfg(test)]
mod limit_tests {
    use super::*;

    #[test]
    fn oversized_ids_list_is_rejected() {
        let ok = Value::Array(vec![Value::from(1); MAX_IDS]);
        assert!(parse(&serde_json::json!({"ids": ok})).is_ok());
        let too_many = Value::Array(vec![Value::from(1); MAX_IDS + 1]);
        assert_eq!(parse(&serde_json::json!({"ids": too_many})), Err(invalid()));
    }
}
