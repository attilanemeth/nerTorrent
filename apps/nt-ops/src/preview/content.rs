//! Whole-torrent warnings projected under the preview's byte budget.

use nt_api::FileIndex;
use nt_api::snapshot::{ContentReason, ContentRisk, ContentWarning, FlaggedFile};
use nt_metainfo::{ContentProfile, Metainfo, Reason, display_path, for_each_finding};
use serde::Serialize;

const MAX_FLAGGED_INDICES: usize = 10_000;
const MAX_SAMPLE_PATH_BYTES: usize = 1024;
const MAX_PREVIEW_SAMPLES: usize = 5;

/// Whole-torrent warning attached to add previews.
#[derive(Debug, Serialize)]
pub struct PreviewContentWarning {
    #[serde(flatten)]
    summary: ContentWarning,
    /// Metainfo indices and their severity. Numeric indices fit within the metainfo file limit.
    flagged_indices: Vec<(usize, ContentRisk)>,
    /// More files were flagged than could fit in the index list.
    indices_truncated: bool,
    /// Number of Danger files, including entries beyond the index limit.
    danger_files: usize,
    /// Total bytes in those Danger files.
    danger_size: u64,
}

#[derive(Clone, Copy)]
pub(super) struct Flag {
    pub(super) risk: ContentRisk,
    pub(super) reason: ContentReason,
}

pub(super) fn flags(
    meta: &Metainfo,
    mut visit: impl FnMut(usize, Flag),
) -> nt_metainfo::ContentCheck {
    for_each_finding(meta, |finding| {
        let risk = match finding.risk {
            nt_metainfo::ContentRisk::None => ContentRisk::None,
            nt_metainfo::ContentRisk::Caution => ContentRisk::Caution,
            nt_metainfo::ContentRisk::Danger => ContentRisk::Danger,
        };
        visit(
            finding.index,
            Flag {
                risk,
                reason: reason(finding.reason),
            },
        );
    })
}

pub(super) struct PreviewContent {
    pub(super) warning: Option<PreviewContentWarning>,
    flags: Vec<Option<Flag>>,
}

impl PreviewContent {
    pub(super) fn new(meta: &Metainfo) -> Self {
        let mut flags_by_index = Vec::new();
        let mut indices = Vec::new();
        let mut danger_files = 0;
        let mut danger_size = 0;
        let check = flags(meta, |index, flag| {
            if flags_by_index.is_empty() {
                flags_by_index.resize(meta.files.len(), None);
            }
            flags_by_index[index] = Some(flag);
            if indices.len() < MAX_FLAGGED_INDICES {
                indices.push((index, flag.risk));
            }
            if flag.risk == ContentRisk::Danger {
                danger_files += 1;
                danger_size += meta.files[index].length;
            }
        });
        let warning = (!indices.is_empty()).then(|| {
            let samples: Vec<_> = check
                .samples
                .into_iter()
                .take(MAX_PREVIEW_SAMPLES)
                .map(|finding| {
                    let flag = flags_by_index[finding.index].expect("sampled finding was visited");
                    let path = meta.storage_relative_path(finding.index).join("/");
                    let path = display_path(&path);
                    let path = if path.len() > MAX_SAMPLE_PATH_BYTES {
                        let start = path.ceil_char_boundary(
                            path.len() - MAX_SAMPLE_PATH_BYTES + '…'.len_utf8(),
                        );
                        format!("…{}", &path[start..])
                    } else {
                        path.into_owned()
                    };
                    FlaggedFile {
                        index: FileIndex(finding.index as u64),
                        reason: flag.reason,
                        risk: flag.risk,
                        path,
                    }
                })
                .collect();
            let risk = if danger_files == 0 {
                ContentRisk::Caution
            } else {
                ContentRisk::Danger
            };
            PreviewContentWarning {
                summary: ContentWarning {
                    media: check.profile == ContentProfile::Media,
                    risk,
                    flagged_files: check.flagged_files,
                    reasons: check.reasons.iter().map(reason).collect(),
                    samples,
                },
                indices_truncated: indices.len() < check.flagged_files as usize,
                flagged_indices: indices,
                danger_files,
                danger_size,
            }
        });
        Self {
            warning,
            flags: flags_by_index,
        }
    }

    pub(super) fn flag(&self, index: FileIndex) -> Option<Flag> {
        self.flags.get(index.0 as usize).copied().flatten()
    }

    pub(super) fn warning_bytes(&self) -> usize {
        self.warning.as_ref().map_or(0, |warning| {
            // Reserve for field names, reasons and maximum-width counters. Each index pair
            // has at most seven digits, quotes around the risk, brackets and separators.
            512 + 20 * warning.flagged_indices.len()
                + warning
                    .summary
                    .samples
                    .iter()
                    .map(|sample| 96 + super::json_string_bytes(&sample.path))
                    .sum::<usize>()
        })
    }
}

fn reason(reason: Reason) -> ContentReason {
    match reason {
        Reason::SpoofedName => ContentReason::SpoofedName,
        Reason::DoubleExtension => ContentReason::DoubleExtension,
        Reason::Shortcut => ContentReason::Shortcut,
        Reason::ProgramInMedia => ContentReason::ProgramInMedia,
        Reason::InstallerNextToMedia => ContentReason::InstallerNextToMedia,
        Reason::ScriptInMedia => ContentReason::ScriptInMedia,
        Reason::NotMediaDespiteName => ContentReason::NotMediaDespiteName,
    }
}
