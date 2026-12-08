//! Transmission-compatible tracker list projection and legacy tracker edits.

use std::collections::{BTreeSet, HashMap, hash_map::Entry};
use std::sync::Arc;

use nt_api::command::{Command, CommandErrorCode, CommandResult};
use nt_api::{TorrentId, TrackerRevision};
use nt_engine::{
    MAX_EDITED_TRACKERS, MAX_TRACKER_URL_BYTES, TorrentDetail, validate_tracker_tiers,
};
use reqwest::Url;
use serde_json::{Map, Value, json};

const EDIT_ERROR: &str = "error setting announce list";
const LIST_ERROR: &str = "Invalid tracker list";

/// IDs are opaque and run-local. Legacy edits preserve IDs of untouched entries.
#[derive(Default)]
pub(super) struct TrackerIds {
    torrents: HashMap<TorrentId, TrackerListIds>,
    next: u64,
    pending: Option<PendingEdit>,
}

struct TrackerListIds {
    revision: TrackerRevision,
    rows: Vec<Vec<u64>>,
}

struct PendingEdit {
    id: TorrentId,
    previous_revision: TrackerRevision,
    tiers: Vec<Vec<String>>,
    list: TrackerListIds,
}

impl TrackerIds {
    pub fn retain(&mut self, snapshot: &nt_api::snapshot::Snapshot) {
        self.torrents
            .retain(|id, _| snapshot.torrents.contains_key(id));
    }

    fn sync(
        &mut self,
        id: TorrentId,
        revision: TrackerRevision,
        tiers: &[Vec<String>],
    ) -> &[Vec<u64>] {
        let list = self.torrents.entry(id).or_insert_with(|| TrackerListIds {
            revision,
            rows: Vec::new(),
        });
        if list.revision != revision
            || list.rows.len() != tiers.len()
            || list
                .rows
                .iter()
                .zip(tiers)
                .any(|(ids, urls)| ids.len() != urls.len())
        {
            // Other clients do not report which entries they rebuilt.
            list.rows = tiers
                .iter()
                .map(|tier| tier.iter().map(|_| next_id(&mut self.next)).collect())
                .collect();
            list.revision = revision;
        }
        &list.rows
    }

    pub fn rows(
        &mut self,
        id: TorrentId,
        revision: TrackerRevision,
        tiers: &[Vec<String>],
    ) -> Vec<Value> {
        // The engine can publish the replacement while an RPC read is sampling
        // trackers. Use its prepared IDs if the sampled list matches the edit.
        if let Some(pending) = self.pending.take_if(|pending| {
            pending.id == id
                && pending.list.revision == revision
                && pending.previous_revision != revision
                && pending.tiers == tiers
        }) {
            self.torrents.insert(id, pending.list);
        }
        let ids = self.sync(id, revision, tiers);
        tiers
            .iter()
            .zip(ids)
            .enumerate()
            .flat_map(|(tier, (urls, ids))| {
                urls.iter().zip(ids).map(move |(url, id)| {
                    let parsed = Url::parse(url).ok();
                    json!({
                        "id": id,
                        "announce": url,
                        "scrape": scrape_url(url, parsed.as_ref()),
                        "sitename": parsed.as_ref().and_then(Url::host_str).unwrap_or_default(),
                        "tier": tier,
                    })
                })
            })
            .collect()
    }

    pub fn finish_edit(&mut self, edit: Edit<'_>, result: CommandResult) -> Result<(), String> {
        let pending = self.pending.take();
        result.map_err(|error| {
            if error.code == CommandErrorCode::InvalidInput {
                if matches!(edit, Edit::List(_)) {
                    LIST_ERROR.into()
                } else {
                    EDIT_ERROR.into()
                }
            } else {
                error.message
            }
        })?;
        if let Some(pending) = pending
            && self
                .torrents
                .get(&pending.id)
                .is_none_or(|current| current.revision == pending.previous_revision)
        {
            self.torrents.insert(pending.id, pending.list);
        }
        Ok(())
    }
}

fn next_id(next: &mut u64) -> u64 {
    let id = *next;
    *next = next.wrapping_add(1);
    id
}

fn scrape_url(raw: &str, parsed: Option<&Url>) -> String {
    let Some(url) = parsed else {
        return String::new();
    };
    if url.scheme() == "udp" {
        return raw.to_owned();
    }
    let Some((parent, name)) = url.path().rsplit_once('/') else {
        return String::new();
    };
    let Some(suffix) = name.strip_prefix("announce") else {
        return String::new();
    };
    let mut scrape = url.clone();
    scrape.set_path(&format!("{parent}/scrape{suffix}"));
    scrape.to_string()
}

pub(super) fn format_list(tiers: &[Vec<String>]) -> String {
    let mut text = String::new();
    for tier in tiers.iter().filter(|tier| !tier.is_empty()) {
        if !text.is_empty() {
            text.push('\n');
        }
        for url in tier {
            text.push_str(url);
            text.push('\n');
        }
    }
    text
}

#[derive(Clone, Copy)]
pub(super) enum Edit<'a> {
    Add(&'a [Value]),
    Remove(&'a [Value]),
    Replace(&'a [Value]),
    List(&'a str),
}

pub(super) fn edits(args: &Map<String, Value>) -> impl Iterator<Item = Edit<'_>> {
    [
        args.get("trackerAdd")
            .and_then(Value::as_array)
            .map(|a| Edit::Add(a)),
        args.get("trackerRemove")
            .and_then(Value::as_array)
            .map(|a| Edit::Remove(a)),
        args.get("trackerReplace")
            .and_then(Value::as_array)
            .map(|a| Edit::Replace(a)),
        args.get("trackerList")
            .and_then(Value::as_str)
            .map(Edit::List),
    ]
    .into_iter()
    .flatten()
}

pub(super) fn fuzz_arguments(args: &Map<String, Value>) {
    let tiers = vec![vec!["https://example.org/announce".to_owned()]];
    for edit in edits(args) {
        let _ = TrackerEditor::new(&tiers, &[vec![0]]).apply(edit, &mut 1);
    }
}

#[derive(Default)]
pub(super) struct TrackerEditor {
    tiers: Vec<EditTier>,
    rows: HashMap<u64, TrackerRow>,
    lookup: Option<UrlLookup>,
    cached_revision: Option<TrackerRevision>,
}

#[derive(Default)]
struct EditTier {
    ids: Vec<u64>,
    sort: bool,
}

struct TrackerRow {
    raw: String,
    tier: usize,
    parsed: Option<Arc<Url>>,
}

#[derive(Default)]
struct UrlLookup {
    urls: HashMap<Arc<Url>, usize>,
    siblings: HashMap<SiblingKey, BTreeSet<(usize, u64)>>,
}

// Keep domain names distinct from IP addresses, just as Url::host() does.
type SiblingKey = (Option<String>, bool, String);

fn sibling_key(url: &Url) -> SiblingKey {
    (
        url.host_str().map(str::to_owned),
        url.domain().is_some(),
        url.path().to_owned(),
    )
}

impl TrackerEditor {
    pub fn prepare(
        &mut self,
        current: &TorrentDetail,
        edit: Edit<'_>,
        tracker_ids: &mut TrackerIds,
    ) -> Result<Command, String> {
        let id = current.id;
        if !matches!(edit, Edit::List(_)) && self.cached_revision != Some(current.tracker_revision)
        {
            let ids = tracker_ids.sync(id, current.tracker_revision, &current.trackers);
            *self = Self::new(&current.trackers, ids);
        }
        self.apply(edit, &mut tracker_ids.next)?;
        let (tiers, rows) = self.snapshot();
        let revision = if tiers == current.trackers {
            current.tracker_revision
        } else {
            current.tracker_revision.next()
        };
        self.cached_revision = Some(revision);
        tracker_ids.pending = Some(PendingEdit {
            id,
            previous_revision: current.tracker_revision,
            tiers: tiers.clone(),
            list: TrackerListIds { revision, rows },
        });
        Ok(Command::ReplaceTrackers {
            id,
            tiers,
            if_current: Some(current.tracker_revision),
        })
    }

    fn new(tiers: &[Vec<String>], ids: &[Vec<u64>]) -> Self {
        let rows = tiers
            .iter()
            .zip(ids)
            .enumerate()
            .flat_map(|(tier, (urls, ids))| {
                urls.iter().zip(ids).map(move |(raw, &id)| {
                    (
                        id,
                        TrackerRow {
                            raw: raw.clone(),
                            tier,
                            parsed: None,
                        },
                    )
                })
            })
            .collect();
        Self {
            tiers: ids
                .iter()
                .map(|ids| EditTier {
                    ids: ids.clone(),
                    sort: false,
                })
                .collect(),
            rows,
            lookup: None,
            cached_revision: None,
        }
    }

    fn lookup(&mut self) -> &mut UrlLookup {
        self.lookup.get_or_insert_with(|| {
            let mut lookup = UrlLookup::default();
            for (&id, row) in &mut self.rows {
                if let Ok(url) = Url::parse(&row.raw) {
                    lookup
                        .siblings
                        .entry(sibling_key(&url))
                        .or_default()
                        .insert((row.tier, id));
                    let url = Arc::new(url);
                    *lookup.urls.entry(Arc::clone(&url)).or_default() += 1;
                    row.parsed = Some(url);
                }
            }
            lookup
        })
    }

    // Transmission groups siblings by host and path. Otherwise add creates a new tier,
    // and replace inherits the removed endpoint's tier.
    fn insert(&mut self, raw: String, url: Url, default_tier: usize, next: &mut u64) {
        let id = next_id(next);
        let lookup = self.lookup();
        let siblings = lookup.siblings.entry(sibling_key(&url)).or_default();
        let tier = siblings.first().map_or(default_tier, |&(tier, _)| tier);
        siblings.insert((tier, id));
        let url = Arc::new(url);
        *lookup.urls.entry(Arc::clone(&url)).or_default() += 1;
        if tier == self.tiers.len() {
            self.tiers.push(EditTier::default());
        }
        self.tiers[tier].ids.push(id);
        self.tiers[tier].sort = true;
        self.rows.insert(
            id,
            TrackerRow {
                raw,
                tier,
                parsed: Some(url),
            },
        );
    }

    fn remove(&mut self, id: u64) -> Option<usize> {
        let row = self.rows.remove(&id)?;
        if let (Some(lookup), Some(url)) = (&mut self.lookup, row.parsed) {
            if let Entry::Occupied(mut count) = lookup.urls.entry(Arc::clone(&url)) {
                *count.get_mut() -= 1;
                if *count.get() == 0 {
                    count.remove();
                }
            }
            if let Entry::Occupied(mut siblings) = lookup.siblings.entry(sibling_key(&url)) {
                siblings.get_mut().remove(&(row.tier, id));
                if siblings.get().is_empty() {
                    siblings.remove();
                }
            }
        }
        Some(row.tier)
    }

    fn apply(&mut self, edit: Edit<'_>, next: &mut u64) -> Result<(), &'static str> {
        let mut changed = false;
        match edit {
            Edit::List(text) => {
                let input = parse_list(text.lines())?;
                *self = Self::default();
                for tier in input {
                    let default_tier = self.tiers.len();
                    for raw in tier {
                        let url = Url::parse(&raw).map_err(|_| LIST_ERROR)?;
                        self.insert(raw, url, default_tier, next);
                    }
                }
                return Ok(());
            }
            Edit::Add(list) => {
                if self.rows.len() >= MAX_EDITED_TRACKERS {
                    return Err(EDIT_ERROR);
                }
                for raw in list.iter().filter_map(Value::as_str) {
                    if let Some(url) = self.new_url(raw) {
                        if self.rows.len() == MAX_EDITED_TRACKERS {
                            return Err(EDIT_ERROR);
                        }
                        self.insert(raw.to_owned(), url, self.tiers.len(), next);
                        changed = true;
                    }
                }
            }
            Edit::Remove(list) => {
                for id in list.iter().filter_map(Value::as_u64) {
                    changed |= self.remove(id).is_some();
                }
            }
            Edit::Replace(list) => {
                if self.rows.len() > MAX_EDITED_TRACKERS {
                    return Err(EDIT_ERROR);
                }
                for [id, raw] in list.as_chunks::<2>().0 {
                    let (Some(id), Some(raw)) = (id.as_u64(), raw.as_str()) else {
                        continue;
                    };
                    if self.rows.contains_key(&id)
                        && let Some(url) = self.new_url(raw)
                        && let Some(tier) = self.remove(id)
                    {
                        self.insert(raw.to_owned(), url, tier, next);
                        changed = true;
                    }
                }
            }
        }
        changed.then_some(()).ok_or(EDIT_ERROR)
    }

    fn new_url(&mut self, raw: &str) -> Option<Url> {
        if raw.len() > MAX_TRACKER_URL_BYTES {
            return None;
        }
        validate_tracker_tiers(&[vec![raw.to_owned()]]).ok()?;
        let url = Url::parse(raw).ok()?;
        (!self.lookup().urls.contains_key(&url)).then_some(url)
    }

    fn snapshot(&mut self) -> (Vec<Vec<String>>, Vec<Vec<u64>>) {
        let mut urls = Vec::new();
        let mut ids = Vec::new();
        for tier in &mut self.tiers {
            tier.ids.retain(|id| self.rows.contains_key(id));
            if tier.ids.is_empty() {
                continue;
            }
            if std::mem::take(&mut tier.sort) {
                tier.ids
                    .sort_unstable_by_key(|id| self.rows[id].raw.as_str());
            }
            urls.push(
                tier.ids
                    .iter()
                    .map(|id| self.rows[id].raw.clone())
                    .collect(),
            );
            ids.push(tier.ids.clone());
        }
        (urls, ids)
    }
}

fn parse_list<'a>(lines: impl Iterator<Item = &'a str>) -> Result<Vec<Vec<String>>, &'static str> {
    let mut tiers = Vec::new();
    let mut tier = Vec::new();
    let mut remaining = MAX_EDITED_TRACKERS;
    for line in lines.map(str::trim) {
        if line.is_empty() {
            if !tier.is_empty() {
                tiers.push(std::mem::take(&mut tier));
            }
        } else {
            remaining = remaining.checked_sub(1).ok_or(LIST_ERROR)?;
            if line.len() > MAX_TRACKER_URL_BYTES {
                return Err(LIST_ERROR);
            }
            tier.push(line.to_owned());
        }
    }
    if !tier.is_empty() {
        tiers.push(tier);
    }
    validate_tracker_tiers(&tiers).map_err(|_| LIST_ERROR)?;
    Ok(tiers)
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn duplicate_tracker_rows_have_distinct_ids_and_remove_independently() {
        let url = "https://tracker.example/announce".to_owned();
        let other = "https://other.example/announce".to_owned();
        let tiers = vec![vec![url.clone()], vec![url.clone(), other.clone()]];
        let (id, revision) = (TorrentId(1), TrackerRevision(0));
        let mut ids = TrackerIds::default();
        let rows = ids.rows(id, revision, &tiers);
        assert_ne!(rows[0]["id"], rows[1]["id"]);
        assert_eq!(ids.rows(id, revision, &tiers), rows);

        for (remove, keep) in [(0, 1), (1, 0)] {
            let mut editor = TrackerEditor::new(&tiers, ids.sync(id, revision, &tiers));
            editor
                .apply(Edit::Remove(&[rows[remove]["id"].clone()]), &mut ids.next)
                .unwrap();
            let (remaining, row_ids) = editor.snapshot();
            validate_tracker_tiers(&remaining).unwrap();
            assert_eq!(row_ids[0][0], rows[keep]["id"].as_u64().unwrap());
            assert_eq!(
                row_ids.last().unwrap().last().copied(),
                rows[2]["id"].as_u64()
            );
            assert_eq!(
                remaining.iter().flatten().collect::<Vec<_>>(),
                [&url, &other]
            );
            assert_eq!(
                editor.apply(Edit::Remove(&[rows[remove]["id"].clone()]), &mut ids.next),
                Err(EDIT_ERROR)
            );
        }
    }

    #[test]
    fn tracker_arguments_follow_transmission_order_and_keep_partial_legacy_edits() {
        let first = "http://tracker.example/announce";
        let sibling = "udp://tracker.example:6969/announce";
        let other = "https://other.example/announce";
        let replacement = "https://replacement.example/announce";
        let mut editor = TrackerEditor::default();
        let mut next = 0;
        editor
            .apply(
                Edit::List(&format!(" {first} \r\n\r\n{other}\r\n")),
                &mut next,
            )
            .expect("list");
        let (_, ids) = editor.snapshot();
        let first_id = ids[0][0];
        let other_id = ids[1][0];
        let arguments = json!({
            "trackerList": "",
            "trackerReplace": [first_id, "bad", first_id, replacement, first_id],
            "trackerRemove": [true, u64::MAX, other_id],
            "trackerAdd": [false, first, "bad", sibling],
        });
        let mut seen = Vec::new();
        for edit in edits(arguments.as_object().expect("arguments")) {
            editor.apply(edit, &mut next).expect("tracker edit");
            seen.push(format_list(&editor.snapshot().0));
        }
        assert_eq!(
            seen,
            [
                format!("{first}\n{sibling}\n\n{other}\n"),
                format!("{first}\n{sibling}\n"),
                format!("{replacement}\n{sibling}\n"),
                String::new(),
            ]
        );
        assert_eq!(
            editor.apply(Edit::Remove(&[json!(other_id)]), &mut next),
            Err(EDIT_ERROR)
        );
        assert_eq!(
            editor.apply(Edit::List(&format!("{first}\n{first}\n")), &mut next),
            Err(LIST_ERROR)
        );
    }

    #[test]
    fn tracker_list_stops_at_first_exceeded_limit() {
        let url = "https://tracker.example/announce";
        let oversized = "x".repeat(MAX_TRACKER_URL_BYTES + 1);
        let tail = || panic!("parsed past the first exceeded limit");
        let too_many =
            std::iter::repeat_n(url, MAX_EDITED_TRACKERS + 1).chain(std::iter::from_fn(tail));
        assert_eq!(parse_list(too_many), Err(LIST_ERROR));
        assert_eq!(
            parse_list(std::iter::once(oversized.as_str()).chain(std::iter::from_fn(tail))),
            Err(LIST_ERROR)
        );
        assert_eq!(
            parse_list(["https:tracker.example/announce?next=http://example.org"].into_iter()),
            Err(LIST_ERROR)
        );
    }

    #[test]
    fn replacement_and_rebuild_invalidate_old_ids_even_when_urls_reappear() {
        let a = "https://a.example/announce";
        let b = "https://b.example/announce";
        let c = "https://c.example/announce";
        let untouched = "https://untouched.example/announce";
        let mut editor = TrackerEditor::default();
        let mut next = 0;
        editor
            .apply(
                Edit::List(&format!("{a}\n\n{b}\n\n{untouched}\n")),
                &mut next,
            )
            .expect("initial trackers");
        let (_, ids) = editor.snapshot();
        let (old_a, old_b, old_untouched) = (ids[0][0], ids[1][0], ids[2][0]);
        let batch = [
            json!(old_a),
            json!(c),
            json!(old_b),
            json!(a),
            json!(old_a),
            json!(b),
        ];
        editor
            .apply(Edit::Replace(&batch), &mut next)
            .expect("replacement");
        let (replaced, ids) = editor.snapshot();
        assert_eq!(
            format_list(&replaced),
            format!("{c}\n\n{a}\n\n{untouched}\n")
        );
        assert_ne!(ids[1][0], old_a);
        assert_eq!(ids[2][0], old_untouched);
        assert_eq!(
            editor.apply(Edit::Remove(&[json!(old_a), json!(old_b)]), &mut next),
            Err(EDIT_ERROR)
        );
        editor
            .apply(Edit::List(&format_list(&replaced)), &mut next)
            .expect("same tiers rebuilt");
        let (rebuilt, rebuilt_ids) = editor.snapshot();
        assert_eq!(rebuilt, replaced);
        for (new, old) in rebuilt_ids
            .into_iter()
            .flatten()
            .zip(ids.into_iter().flatten())
        {
            assert_ne!(new, old);
            assert_eq!(
                editor.apply(Edit::Remove(&[json!(old)]), &mut next),
                Err(EDIT_ERROR)
            );
        }
    }

    #[test]
    fn legacy_edits_use_normalized_urls_and_update_the_earliest_sibling_tier() {
        let old = format!(
            "https://tracker.example/announce?key={}",
            "x".repeat(1024 * 1024)
        );
        let sibling = "udp://tracker.example:80/announce";
        let other = "https://other.example/announce";
        let tiers = vec![vec![old], vec![sibling.to_owned()]];
        let mut editor = TrackerEditor::new(&tiers, &[vec![0], vec![1]]);
        let mut next = 2;

        let mut add = vec![json!("udp://tracker.example:80/announce"); 100];
        add.extend([json!("https://OTHER.example:443/announce"), json!(other)]);
        editor.apply(Edit::Add(&add), &mut next).unwrap();
        assert_eq!(next, 3);

        let mut replacements: Vec<_> = std::iter::repeat_n([json!(u64::MAX), json!(other)], 100)
            .flatten()
            .collect();
        replacements.extend([json!(0), json!("http://tracker.example/announce")]);
        editor
            .apply(Edit::Replace(&replacements), &mut next)
            .unwrap();
        let (remaining, ids) = editor.snapshot();
        assert_eq!(
            format_list(&remaining),
            format!(
                "http://tracker.example/announce\n{sibling}\n\nhttps://OTHER.example:443/announce\n"
            )
        );
        assert_eq!(ids, [vec![3, 1], vec![2]]);
        validate_tracker_tiers(&remaining).unwrap();
    }
}
