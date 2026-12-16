//! Converts compact preview selections into the engine's priority-pair command.

use std::collections::HashMap;
use std::path::PathBuf;

use nt_api::command::FilePriority;
use nt_api::snapshot::ContentRisk;
use nt_api::{FileIndex, TorrentId};
use nt_engine::{Engine, MagnetSelectionPolicy};
use nt_metainfo::{FileEntry, Metainfo};
use serde::Serialize;

use crate::files::{fits_priority_batch, folder_prefix, selectable_file};
use crate::{
    Error, MagnetSelectionSummaryArgs, PreviewDangerSelection, PreviewFolder,
    PreviewSelectionRules, Result, SkipDefaultSelection,
};

use super::{admit, content, on_worker, parse, read, selectable, verify_hash};

type Priorities = Vec<(FileIndex, FilePriority)>;

fn priority_batch_count(meta: &Metainfo) -> Result<usize> {
    let count = selectable(meta).count();
    // Match the engine's priority-pair mailbox ceiling before allocating the batch.
    if !fits_priority_batch(count) {
        return Err(Error::new(
            "File selection exceeds the priority batch limit.",
        ));
    }
    Ok(count)
}

pub(super) fn expand_skip_default(
    meta: &Metainfo,
    selection: SkipDefaultSelection,
) -> Result<Priorities> {
    verify_hash(meta, &selection.info_hash)?;
    let count = priority_batch_count(meta)?;
    let mut exceptions = selection.exceptions;
    if exceptions.len() > count {
        return Err(Error::new(
            "File selection exceeds the priority batch limit.",
        ));
    }
    exceptions.sort_unstable_by_key(|&(index, _)| index);
    if exceptions.windows(2).any(|pair| pair[0].0 == pair[1].0)
        || exceptions.iter().any(|&(index, priority)| {
            priority == FilePriority::Skip || selectable_file(meta, index).is_none()
        })
    {
        return Err(Error::new("Invalid file selection exception."));
    }
    let mut exceptions = exceptions.into_iter().peekable();
    let mut files = Vec::with_capacity(count);
    files.extend(selectable(meta).map(|(index, _)| {
        exceptions
            .next_if(|&(wanted, _)| wanted == index)
            .unwrap_or((index, FilePriority::Skip))
    }));
    Ok(files)
}

#[derive(Clone, Copy, Default)]
struct Choices {
    wanted: Option<(usize, bool)>,
    priority: Option<(usize, FilePriority)>,
}

impl Choices {
    fn apply(&mut self, other: Self) {
        if let Some((order, _)) = other.wanted
            && self.wanted.is_none_or(|(current, _)| order > current)
        {
            self.wanted = other.wanted;
        }
        if let Some((order, _)) = other.priority
            && self.priority.is_none_or(|(current, _)| order > current)
        {
            self.priority = other.priority;
        }
    }
}

struct ResolvedFile<'a> {
    index: FileIndex,
    file: &'a FileEntry,
    priority: FilePriority,
    risk: ContentRisk,
}

fn resolved_rules(
    meta: &Metainfo,
    rules: PreviewSelectionRules,
) -> Result<(usize, impl Iterator<Item = ResolvedFile<'_>>)> {
    verify_hash(meta, &rules.info_hash)?;
    let count = priority_batch_count(meta)?;
    if rules.edits.len() > nt_metainfo::MAX_PATH_COMPONENTS {
        return Err(Error::new("File selection exceeds the edit limit."));
    }
    let danger = rules.danger_selection;
    if danger
        .as_ref()
        .is_some_and(|edit| edit.after_edits > rules.edits.len())
    {
        return Err(Error::new("Invalid suspicious file selection edit."));
    }
    let mut risks = Vec::new();
    if danger.is_some() || rules.include_flagged {
        risks.resize(meta.files.len(), ContentRisk::None);
        content::flags(meta, |index, flag| risks[index] = flag.risk);
    }
    let invalid = || Error::new("Invalid file or folder selection edit.");
    let mut files = HashMap::<FileIndex, Choices>::new();
    let mut folders = HashMap::<&[String], Choices>::new();
    // Build the match tables from verified components, never paths supplied by the caller.
    for (order, edit) in rules.edits.into_iter().enumerate() {
        let file = selectable_file(meta, edit.index).ok_or_else(invalid)?;
        if (edit.wanted.is_none() && edit.priority.is_none())
            || edit.priority == Some(FilePriority::Skip)
        {
            return Err(invalid());
        }
        let target = match edit.folder_depth {
            Some(depth) => folders
                .entry(folder_prefix(meta, file, depth).ok_or_else(invalid)?)
                .or_default(),
            None => files.entry(edit.index).or_default(),
        };
        let order = order * 2 + 1;
        target.apply(Choices {
            wanted: edit.wanted.map(|wanted| (order, wanted)),
            priority: edit.priority.map(|priority| (order, priority)),
        });
    }
    let resolved = selectable(meta).map(move |(index, file)| {
        let mut choice = Choices::default();
        if !folders.is_empty() {
            for depth in 0..file.path.len() {
                if let Some(&folder) = folders.get(&file.path[..depth]) {
                    choice.apply(folder);
                }
            }
        }
        if let Some(&file) = files.get(&index) {
            choice.apply(file);
        }
        let risk = risks.get(index.0 as usize).copied().unwrap_or_default();
        if let Some(edit) = &danger
            && risk == ContentRisk::Danger
        {
            choice.apply(Choices {
                wanted: Some((edit.after_edits * 2, edit.wanted)),
                priority: None,
            });
        }
        let wanted = choice
            .wanted
            .map_or(rules.default_wanted, |(_, wanted)| wanted);
        let priority = if wanted {
            choice
                .priority
                .map_or(FilePriority::Normal, |(_, priority)| priority)
        } else {
            FilePriority::Skip
        };
        ResolvedFile {
            index,
            file,
            priority,
            risk,
        }
    });
    Ok((count, resolved))
}

pub(super) fn expand_rules(meta: &Metainfo, rules: PreviewSelectionRules) -> Result<Priorities> {
    expand_rules_with_wanted(meta, rules).map(|(priorities, _)| priorities)
}

fn expand_rules_with_wanted(
    meta: &Metainfo,
    rules: PreviewSelectionRules,
) -> Result<(Priorities, bool)> {
    let auto_skip = rules.default_wanted
        && rules
            .danger_selection
            .as_ref()
            .is_some_and(|edit| !edit.wanted);
    let (count, resolved) = resolved_rules(meta, rules)?;
    let mut all_danger = count > 0;
    let mut priorities = Vec::with_capacity(count);
    let mut any_wanted = false;
    for ResolvedFile {
        index,
        priority,
        risk,
        ..
    } in resolved
    {
        all_danger &= risk == ContentRisk::Danger;
        any_wanted |= priority != FilePriority::Skip;
        if priority != FilePriority::Normal {
            priorities.push((index, priority));
        }
    }
    if !(any_wanted || auto_skip && all_danger) {
        return Err(Error::new("Select at least one file to download."));
    }
    Ok((priorities, any_wanted))
}

/// Builds the host's default held-magnet selection using the same Danger rule as previews.
/// The preference is read when verified metadata is available on the blocking worker.
/// If the rule excludes every selectable file, the user can still make a manual selection.
pub fn magnet_selection_policy(
    skip_suspicious_files: impl Fn() -> bool + Send + Sync + 'static,
) -> MagnetSelectionPolicy {
    std::sync::Arc::new(move |meta| {
        if !skip_suspicious_files() {
            return Some(Vec::new());
        }
        let rules = PreviewSelectionRules {
            info_hash: meta.info_hash.to_string(),
            default_wanted: true,
            danger_selection: Some(PreviewDangerSelection {
                after_edits: 0,
                wanted: false,
            }),
            include_flagged: false,
            edits: Vec::new(),
        };
        match expand_rules_with_wanted(meta, rules) {
            Ok((priorities, true)) => Some(priorities),
            Ok((_, false)) => None,
            Err(error) => {
                tracing::warn!(%error, "could not select default magnet files");
                None
            }
        }
    })
}

/// Selected file count and payload bytes for a whole torrent.
#[derive(Debug, Default, PartialEq, Eq, Serialize)]
pub struct PreviewSelectionSummary {
    /// Number of wanted files, including zero-byte files.
    pub selected: usize,
    /// Number of selected flagged files when requested.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub flagged_selected: Option<usize>,
    /// Sum of the wanted file lengths.
    pub size: u64,
    /// Counts for the requested folder, if provided.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub folder: Option<PreviewFolderSummary>,
}

/// Selection counts for all selectable files in a folder.
#[derive(Debug, Default, PartialEq, Eq, Serialize)]
pub struct PreviewFolderSummary {
    /// Number of wanted files in the folder.
    pub selected: usize,
    /// Total number of selectable files in the folder.
    pub count: usize,
}

pub(super) fn summarize_rules(
    meta: &Metainfo,
    rules: PreviewSelectionRules,
    folder: Option<PreviewFolder>,
) -> Result<PreviewSelectionSummary> {
    let include_flagged = rules.include_flagged;
    let (_, resolved) = resolved_rules(meta, rules)?;
    let mut folder = folder
        .map(|folder| {
            selectable_file(meta, folder.index)
                .and_then(|file| folder_prefix(meta, file, folder.folder_depth))
                .map(|prefix| (prefix, PreviewFolderSummary::default()))
                .ok_or_else(|| Error::new("Invalid selection summary folder."))
        })
        .transpose()?;
    let mut summary = PreviewSelectionSummary::default();
    let mut flagged_selected = 0;
    for ResolvedFile {
        file,
        priority,
        risk,
        ..
    } in resolved
    {
        let wanted = priority != FilePriority::Skip;
        if wanted {
            summary.selected += 1;
            summary.size += file.length;
            flagged_selected += usize::from(risk != ContentRisk::None);
        }
        if let Some((prefix, counts)) = &mut folder
            && file.path.len() > prefix.len()
            && file.path.starts_with(prefix)
        {
            counts.count += 1;
            counts.selected += usize::from(wanted);
        }
    }
    summary.flagged_selected = include_flagged.then_some(flagged_selected);
    summary.folder = folder.map(|(_, counts)| counts);
    Ok(summary)
}

pub(crate) enum CompactSelection {
    SkipDefault(SkipDefaultSelection),
    Rules(PreviewSelectionRules),
}

impl CompactSelection {
    pub(crate) fn from_options(
        skip_default: Option<SkipDefaultSelection>,
        rules: Option<PreviewSelectionRules>,
        priorities: &Priorities,
    ) -> Result<Option<Self>> {
        match (skip_default, rules) {
            (None, None) => Ok(None),
            (Some(selection), None) if priorities.is_empty() => {
                Ok(Some(Self::SkipDefault(selection)))
            }
            (Some(_), None) => Err(Error::new(
                "Supply either file priorities or a Skip default.",
            )),
            (None, Some(rules)) if priorities.is_empty() => Ok(Some(Self::Rules(rules))),
            _ => Err(Error::new("Supply only one file selection format.")),
        }
    }

    fn expand(self, meta: &Metainfo) -> Result<Priorities> {
        match self {
            Self::SkipDefault(selection) => expand_skip_default(meta, selection),
            Self::Rules(rules) => expand_rules(meta, rules),
        }
    }
}

pub(crate) async fn magnet_priorities(
    engine: &Engine,
    id: TorrentId,
    selection: CompactSelection,
) -> Result<Priorities> {
    with_held_metainfo(engine, id, move |meta| selection.expand(meta)).await
}

async fn with_held_metainfo<T: Send + 'static>(
    engine: &Engine,
    id: TorrentId,
    project: impl FnOnce(&Metainfo) -> Result<T> + Send + 'static,
) -> Result<T> {
    let permit = admit()?;
    let meta = engine
        .held_magnet_metainfo(id)
        .await?
        .ok_or_else(|| Error::new("Magnet metadata is still pending."))?;
    on_worker(permit, move || project(&meta)).await
}

/// Counts wanted files and bytes from a held magnet's verified metainfo, optionally by folder.
pub async fn magnet_selection_summary(
    engine: &Engine,
    args: MagnetSelectionSummaryArgs,
) -> Result<PreviewSelectionSummary> {
    with_held_metainfo(engine, args.id, move |meta| {
        summarize_rules(meta, args.rules, args.folder)
    })
    .await
}

/// Counts a selection and optional folder from verified uploaded metainfo on a blocking worker.
pub async fn torrent_selection_summary_bytes(
    bytes: Vec<u8>,
    rules: PreviewSelectionRules,
    folder: Option<PreviewFolder>,
) -> Result<PreviewSelectionSummary> {
    on_worker(admit()?, move || {
        summarize_rules(&parse(&bytes)?, rules, folder)
    })
    .await
}

/// Counts a selection and optional folder from verified local metainfo on a blocking worker.
pub async fn torrent_selection_summary_path(
    path: PathBuf,
    rules: PreviewSelectionRules,
    folder: Option<PreviewFolder>,
) -> Result<PreviewSelectionSummary> {
    on_worker(admit()?, move || {
        summarize_rules(&parse(&read(&path)?)?, rules, folder)
    })
    .await
}

fn prepare_submission(
    bytes: Vec<u8>,
    info_hash: Option<String>,
    priorities: Priorities,
    selection: Option<CompactSelection>,
) -> Result<(Vec<u8>, Priorities)> {
    if let Some(selection) = selection {
        let meta = parse(&bytes)?;
        if let Some(hash) = info_hash {
            verify_hash(&meta, &hash)?;
        }
        let files = selection.expand(&meta)?;
        return Ok((bytes, files));
    }
    if let Some(hash) = info_hash {
        let meta = parse(&bytes)?;
        // Legacy desktop previews used the 20-byte swarm ID.
        if meta.info_hash.wire_id().to_hex() != hash {
            verify_hash(&meta, &hash)?;
        }
    }
    Ok((bytes, priorities))
}

/// Verifies the exact bytes that will be added and expands a compact selection if supplied.
pub async fn prepare_torrent_upload(
    bytes: Vec<u8>,
    info_hash: Option<String>,
    priorities: Priorities,
    skip_default: Option<SkipDefaultSelection>,
    rules: Option<PreviewSelectionRules>,
) -> Result<(Vec<u8>, Priorities)> {
    let selection = CompactSelection::from_options(skip_default, rules, &priorities)?;
    if info_hash.is_none() && selection.is_none() {
        return Ok((bytes, priorities));
    }
    on_worker(admit()?, move || {
        prepare_submission(bytes, info_hash, priorities, selection)
    })
    .await
}

/// Reads and verifies the exact local bytes that will be added, then resolves the selection.
pub async fn prepare_local_torrent(
    path: PathBuf,
    info_hash: Option<String>,
    priorities: Priorities,
    skip_default: Option<SkipDefaultSelection>,
    rules: Option<PreviewSelectionRules>,
) -> Result<(Vec<u8>, Priorities)> {
    let selection = CompactSelection::from_options(skip_default, rules, &priorities)?;
    on_worker(admit()?, move || {
        prepare_submission(read(&path)?, info_hash, priorities, selection)
    })
    .await
}
