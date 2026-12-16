use nt_api::snapshot::{ContentReason, ContentRisk, ContentWarning, FlaggedFile};
use nt_api::{FileIndex, TorrentId, alert::Alert};
use nt_metainfo::{Metainfo, Reason, check_content};

/// One check per library entry, even if a cached magnet later publishes metainfo
/// through its live handle. Only entries added this run can owe a notification.
pub(super) enum TorrentContent {
    New,
    Restored,
    Clear,
    Warning {
        warning: Box<ContentWarning>,
        notify: bool,
    },
}

impl TorrentContent {
    pub(super) fn check(&mut self, meta: &Metainfo) {
        let notify = match self {
            Self::New => true,
            Self::Restored => false,
            Self::Clear | Self::Warning { .. } => return,
        };
        let result = check_content(meta);
        let risk = api_risk(result.risk);
        *self = if risk == ContentRisk::None {
            Self::Clear
        } else {
            Self::Warning {
                warning: Box::new(ContentWarning {
                    risk,
                    media: result.profile == nt_metainfo::ContentProfile::Media,
                    flagged_files: result.flagged_files,
                    reasons: result.reasons.iter().map(api_reason).collect(),
                    samples: result
                        .samples
                        .into_iter()
                        .map(|finding| FlaggedFile {
                            index: FileIndex(finding.index as u64),
                            reason: api_reason(finding.reason),
                            risk: api_risk(finding.risk),
                            path: meta
                                .files
                                .get(finding.index)
                                .map(|file| sample_path(&file.path))
                                .unwrap_or_default(),
                        })
                        .collect(),
                }),
                notify,
            }
        };
    }

    pub(super) fn warning(&self) -> Option<&ContentWarning> {
        match self {
            Self::Warning { warning, .. } => Some(warning),
            _ => None,
        }
    }

    pub(super) fn risk(&self) -> ContentRisk {
        self.warning()
            .map_or(ContentRisk::None, |warning| warning.risk)
    }

    pub(super) fn take_alert(&mut self, id: TorrentId) -> Option<Alert> {
        let Self::Warning { warning, notify } = self else {
            return None;
        };
        std::mem::take(notify).then_some(Alert::SuspiciousContent {
            id,
            risk: warning.risk,
        })
    }
}

fn api_risk(risk: nt_metainfo::ContentRisk) -> ContentRisk {
    match risk {
        nt_metainfo::ContentRisk::None => ContentRisk::None,
        nt_metainfo::ContentRisk::Caution => ContentRisk::Caution,
        nt_metainfo::ContentRisk::Danger => ContentRisk::Danger,
    }
}

fn api_reason(reason: Reason) -> ContentReason {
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

fn sample_path(components: &[String]) -> String {
    const MAX_BYTES: usize = 1024;
    let path = components.join("/");
    let display = nt_metainfo::display_path(&path);
    if display.len() <= MAX_BYTES {
        return display.into_owned();
    }
    let start = display.ceil_char_boundary(display.len() - MAX_BYTES + '…'.len_utf8());
    format!("…{}", &display[start..])
}
