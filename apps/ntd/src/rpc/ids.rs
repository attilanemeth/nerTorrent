//! The `ids` argument of Transmission's torrent methods.
//!
//! `ids` may be absent (all torrents), a number (`TorrentId.0`), a hash string, an array of
//! those, or the string `"recently-active"` (see `docs/DAEMON.md` §5).

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use nt_api::TorrentId;
use nt_api::snapshot::{Snapshot, TorrentRow};
use serde_json::Value;

/// What the caller asked for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Ids {
    /// `ids` absent (or null): every torrent.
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

/// Parses `arguments.ids`.
///
/// # Errors
/// `"invalid ids"` for a negative or fractional number, a string that is neither a hash nor
/// `"recently-active"`, `"recently-active"` inside an array, or any other JSON type.
pub fn parse(arguments: &Value) -> Result<Ids, String> {
    parse_arg(arguments.get("ids"))
}

pub(super) fn parse_arg(ids: Option<&Value>) -> Result<Ids, String> {
    match ids {
        None | Some(Value::Null) => Ok(Ids::All),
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

/// Upper bound on one `ids` list, far above any real client, to bound allocation.
const MAX_IDS: usize = 100_000;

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

/// Keeps the timestamp of each row's last observed change, including between client polls.
#[derive(Debug, Default)]
pub(super) struct Activity {
    previous: Option<Arc<Snapshot>>,
    changed: HashMap<TorrentId, Instant>,
}

impl Activity {
    pub fn observe(&mut self, snapshot: &Arc<Snapshot>, now: Instant) {
        if self
            .previous
            .as_ref()
            .is_some_and(|old| old.version == snapshot.version)
        {
            return;
        }
        self.changed
            .retain(|id, _| snapshot.torrents.contains_key(id));
        for (id, torrent) in &snapshot.torrents {
            let previous = self.previous.as_ref().and_then(|old| old.torrents.get(id));
            if previous.is_none_or(|old| old.row != torrent.row) {
                self.changed.insert(*id, now);
            }
        }
        self.previous = Some(Arc::clone(snapshot));
    }

    fn recent(&self, id: TorrentId, now: Instant) -> bool {
        self.changed
            .get(&id)
            .is_some_and(|changed| now.duration_since(*changed) < Duration::from_secs(60))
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
    match ids {
        Ids::All => snapshot
            .torrents
            .keys()
            .chain(pending.keys())
            .copied()
            .collect(),
        Ids::RecentlyActive => snapshot
            .torrents
            .keys()
            .copied()
            .filter(|&id| activity.recent(id, now))
            .chain(pending.keys().copied())
            .collect(),
        Ids::List(refs) => {
            let mut seen = HashSet::new();
            refs.iter()
                .filter_map(|r| match r {
                    IdRef::Id(id) => (snapshot.torrents.contains_key(id)
                        || pending.contains_key(id))
                    .then_some(*id),
                    IdRef::Hash(hash) => index.get(hash),
                })
                .filter(|id| seen.insert(*id))
                .collect()
        }
    }
}

/// Reads hashes from an already accepted magnet when the engine reports a duplicate.
/// Never panics on any input.
pub fn magnet_hash(uri: &str) -> Option<String> {
    let query = uri.trim().strip_prefix("magnet:?")?;
    let mut v2 = None;
    for (key, value) in query.split('&').filter_map(|part| part.split_once('=')) {
        if form_decode(key).as_deref() != Some("xt") {
            continue;
        }
        let Some(value) = form_decode(value).map(|s| s.to_ascii_lowercase()) else {
            continue;
        };
        if let Some(hash) = value.strip_prefix("urn:btih:")
            && let Some(hash) = if hash.len() == 40 {
                parse_hash(hash)
            } else {
                base32_hash(hash)
            }
        {
            return Some(hash);
        }
        if let Some(hash) = value
            .strip_prefix("urn:btmh:1220")
            .filter(|hash| hash.len() == 64)
        {
            v2 = parse_hash(hash);
        }
    }
    v2
}

fn form_decode(value: &str) -> Option<String> {
    let mut bytes = Vec::with_capacity(value.len());
    let mut input = value.bytes();
    while let Some(byte) = input.next() {
        bytes.push(match byte {
            b'%' => {
                let a = char::from(input.next()?).to_digit(16)?;
                let b = char::from(input.next()?).to_digit(16)?;
                (a * 16 + b) as u8
            }
            b'+' => b' ',
            byte => byte,
        });
    }
    String::from_utf8(bytes).ok()
}

fn base32_hash(hash: &str) -> Option<String> {
    use std::fmt::Write as _;

    if hash.len() != 32 {
        return None;
    }
    let mut result = String::with_capacity(40);
    for chunk in hash.as_bytes().as_chunks::<8>().0 {
        let mut bits = 0u64;
        for &byte in chunk {
            let digit = match byte {
                b'a'..=b'z' => byte - b'a',
                b'2'..=b'7' => byte - b'2' + 26,
                _ => return None,
            };
            bits = (bits << 5) | u64::from(digit);
        }
        write!(result, "{bits:010x}").ok()?;
    }
    Some(result)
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
    fn absent_and_null_mean_all() {
        assert_eq!(parse(&json!({})), Ok(Ids::All));
        assert_eq!(parse(&json!(null)), Ok(Ids::All));
        assert_eq!(parse(&args(json!(null))), Ok(Ids::All));
    }

    #[test]
    fn number_hash_and_arrays() {
        assert_eq!(
            parse(&args(json!(7))),
            Ok(Ids::List(vec![IdRef::Id(TorrentId(7))]))
        );
        assert_eq!(
            parse(&args(json!(H1))),
            Ok(Ids::List(vec![IdRef::Hash(H1.into())]))
        );
        assert_eq!(
            parse(&args(json!([1, H1.to_uppercase(), 2]))),
            Ok(Ids::List(vec![
                IdRef::Id(TorrentId(1)),
                IdRef::Hash(H1.into()),
                IdRef::Id(TorrentId(2)),
            ]))
        );
        assert_eq!(parse(&args(json!([]))), Ok(Ids::List(vec![])));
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
            json!(-1),
            json!(1.5),
            json!("nonsense"),
            json!("0123"),
            json!(format!("{}g", &H1[..39])),
            json!(true),
            json!({"a": 1}),
            json!([1, "x"]),
        ] {
            assert_eq!(
                parse(&args(bad.clone())),
                Err("invalid ids".into()),
                "{bad}"
            );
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

    #[test]
    fn duplicate_magnet_hash_supports_the_wire_identifiers() {
        assert_eq!(
            magnet_hash(&format!("magnet:?dn=x&xt=urn%3Abtih%3A{H1}")),
            Some(H1.into())
        );
        assert_eq!(
            magnet_hash("magnet:?xt=urn:btih:77777777777777777777777777777777"),
            Some(H2.into())
        );
        let v2 = format!("magnet:?xt=urn:btmh:1220{H2}000000000000000000000000");
        assert_eq!(magnet_hash(&v2), Some(H2.into()));
        assert_eq!(
            magnet_hash(&format!("{v2}&xt=urn:btih:{H1}")),
            Some(H1.into())
        );
    }
}

#[cfg(test)]
mod limit_tests {
    use super::*;

    #[test]
    fn oversized_ids_list_is_rejected() {
        let ok = Value::Array(vec![Value::from(1); MAX_IDS]);
        assert!(parse_arg(Some(&ok)).is_ok());
        let too_many = Value::Array(vec![Value::from(1); MAX_IDS + 1]);
        assert_eq!(parse_arg(Some(&too_many)), Err(invalid()));
    }
}
