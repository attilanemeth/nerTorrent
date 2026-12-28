//! Heuristic check for torrents that look like malware disguised as media.
//!
//! The check looks only at the torrent name and the file list (paths and sizes). It never reads
//! file contents, never talks to the network and never blocks anything. A result is a hint for
//! the user: [`ContentRisk::None`] does **not** mean the content is safe, and a finding can be a
//! false positive (for example a Blu-ray menu `.jar` outside a `BDMV` directory, or a video course
//! that ships a helper program).
//!
//! File indices are original [`Metainfo::files`] indices. BEP 47 padding files and symlinks are
//! skipped, but still count for numbering. Parsed torrents use their effective local names,
//! including storage path mappings and root overrides, without changing wire metadata.
//!
//! The pass is O(files) and does not allocate per file. At most [`MAX_SAMPLES`] findings are kept.

use crate::Metainfo;

/// Maximum number of entries in [`ContentCheck::samples`].
pub const MAX_SAMPLES: usize = 20;

/// How suspicious a torrent or a single file looks. This is a heuristic, never proof of safety.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub enum ContentRisk {
    /// Nothing suspicious was found. This does not mean the content is safe.
    #[default]
    None,
    /// Worth a look, but common in legitimate torrents (for example scripts in a video course).
    Caution,
    /// A pattern that malware commonly uses, for example a program inside a video torrent.
    Danger,
}

/// What kind of payload the torrent looks like, judged from sizes and the name.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum ContentProfile {
    /// Mostly video or audio, or a release-like name (`1080p`, `S01E02`, `BluRay`, ...).
    Media,
    /// No media, and programs or archives make up most of the bytes.
    Software,
    /// Some media, but not most of the bytes and no release-like name.
    Mixed,
    /// Anything else (documents, pictures, empty torrents).
    #[default]
    Other,
}

/// Why a file was flagged. The declaration order is the tie-break order used when several
/// reasons apply to one file at the same risk (the first listed wins), except that
/// [`Reason::InstallerNextToMedia`] and [`Reason::NotMediaDespiteName`] are more specific than
/// [`Reason::ProgramInMedia`] and win over it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Reason {
    /// A path component of the file contains a bidirectional embedding, override or isolate
    /// control (U+202A-202E, U+2066-2069), or, for a program, script or shortcut only, a
    /// directional mark or zero-width character (U+200B-200F, U+061C, U+FEFF). These can disguise
    /// the real extension. Danger in every profile.
    SpoofedName,
    /// A media or document extension followed by a program, script or shortcut extension, such as
    /// `movie.mkv.exe` or `movie.mp4      .exe`. Danger in every profile.
    DoubleExtension,
    /// A Windows shortcut. `.lnk` and `.scf` are Danger in every profile. `.url` is Caution in
    /// every profile, because many legitimate torrents ship "Visit site.url" files.
    Shortcut,
    /// A Windows or macOS program or installer in a media torrent. Danger.
    ProgramInMedia,
    /// A program whose path says codec, player, setup or install, in a media torrent. Danger.
    InstallerNextToMedia,
    /// A script (`.js`, `.vbs`, `.ps1`, `.bat`, `.cmd`, `.sh`, `.command`) in a media torrent.
    /// Caution only, because video courses ship exercise scripts.
    ScriptInMedia,
    /// A release-like torrent name, but the largest file is a program (Danger) or an archive
    /// (Caution, a common password-protected fake).
    NotMediaDespiteName,
}

impl Reason {
    /// Every reason, in declaration order.
    pub const ALL: [Self; 7] = [
        Self::SpoofedName,
        Self::DoubleExtension,
        Self::Shortcut,
        Self::ProgramInMedia,
        Self::InstallerNextToMedia,
        Self::ScriptInMedia,
        Self::NotMediaDespiteName,
    ];

    const fn bit(self) -> u8 {
        1 << self as u8
    }
}

/// A small set of [`Reason`]s.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct ReasonSet(u8);

impl ReasonSet {
    /// The empty set.
    pub const EMPTY: Self = Self(0);

    /// Whether `reason` is in the set.
    #[must_use]
    pub const fn contains(self, reason: Reason) -> bool {
        self.0 & reason.bit() != 0
    }

    /// Whether the set has no reasons.
    #[must_use]
    pub const fn is_empty(self) -> bool {
        self.0 == 0
    }

    /// Number of reasons in the set.
    #[must_use]
    pub const fn len(self) -> usize {
        self.0.count_ones() as usize
    }

    /// The reasons in the set, in declaration order.
    pub fn iter(self) -> impl Iterator<Item = Reason> {
        Reason::ALL.into_iter().filter(move |r| self.contains(*r))
    }

    pub(crate) fn insert(&mut self, reason: Reason) {
        self.0 |= reason.bit();
    }
}

/// One flagged file. A file gets at most one finding: its highest-risk reason.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Finding {
    /// Original index into [`Metainfo::files`].
    pub index: usize,
    /// Why the file was flagged.
    pub reason: Reason,
    /// Risk of this single file.
    pub risk: ContentRisk,
}

/// Result of [`check_content`]. A heuristic hint, never proof of safety.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ContentCheck {
    /// The highest risk over all findings ([`ContentRisk::None`] without findings).
    pub risk: ContentRisk,
    /// What the torrent looks like overall.
    pub profile: ContentProfile,
    /// Number of flagged files over the whole torrent (saturating).
    pub flagged_files: u32,
    /// Every reason seen, including for files that did not make it into `samples`.
    pub reasons: ReasonSet,
    /// Up to [`MAX_SAMPLES`] findings ordered by risk (highest first), then file size (largest
    /// first), then index.
    pub samples: Vec<Finding>,
}

/// One input file for [`check_files`].
#[derive(Debug, Clone, Copy)]
pub struct ContentFile<'a> {
    /// Original file index, reported in [`Finding::index`].
    pub index: usize,
    /// Sanitised path components.
    pub path: &'a [String],
    /// Length in bytes.
    pub length: u64,
    /// BEP 47 padding entry. Skipped.
    pub pad: bool,
    /// BEP 47 symlink entry. Skipped.
    pub symlink: bool,
}

impl<'a> ContentFile<'a> {
    /// A regular file.
    #[must_use]
    pub const fn new(index: usize, path: &'a [String], length: u64) -> Self {
        Self {
            index,
            path,
            length,
            pad: false,
            symlink: false,
        }
    }
}

/// Checks a parsed torrent. See the [module documentation](self) for the limits of this check.
#[must_use]
pub fn check_content(meta: &Metainfo) -> ContentCheck {
    for_each_finding(meta, |_| {})
}

/// Visits every flagged file in metainfo order while producing the same summary as
/// [`check_content`]. The callback can retain just the findings it needs.
pub fn for_each_finding(meta: &Metainfo, visit: impl FnMut(Finding)) -> ContentCheck {
    let name = if meta.is_single_file() && meta.storage_paths.is_some() {
        meta.storage_relative_path(0)
            .last()
            .map_or(meta.name.as_str(), String::as_str)
    } else {
        meta.storage_root_name()
    };
    summarize(
        name,
        meta.files.iter().enumerate().map(|(index, f)| ContentFile {
            index,
            path: meta.storage_relative_path(index),
            length: f.length,
            pad: f.pad,
            symlink: f.symlink,
        }),
        visit,
    )
}

/// Lower-level entry of [`check_content`] working on a torrent name and a file list, so it can be
/// used without real metainfo. The iterator is walked twice, so it must be cheap to clone.
#[must_use]
pub fn check_files<'a, I>(name: &str, files: I) -> ContentCheck
where
    I: IntoIterator<Item = ContentFile<'a>>,
    I::IntoIter: Clone,
{
    summarize(name, files.into_iter(), |_| {})
}

fn summarize<'a>(
    name: &str,
    files: impl Iterator<Item = ContentFile<'a>> + Clone,
    mut visit: impl FnMut(Finding),
) -> ContentCheck {
    let mut top: Vec<(Finding, u64)> = Vec::new();
    let mut flagged: u32 = 0;
    let mut reasons = ReasonSet::EMPTY;
    let mut risk = ContentRisk::None;
    let profile = run(name, files, &mut |finding, size| {
        visit(finding);
        flagged = flagged.saturating_add(1);
        reasons.insert(finding.reason);
        risk = risk.max(finding.risk);
        top.push((finding, size));
        if top.len() > MAX_SAMPLES
            && let Some(worst) = (0..top.len()).max_by_key(|&i| sort_key(&top[i]))
        {
            top.swap_remove(worst);
        }
    });
    top.sort_by_key(sort_key);
    ContentCheck {
        risk,
        profile,
        flagged_files: flagged,
        reasons,
        samples: top.into_iter().map(|(f, _)| f).collect(),
    }
}

/// Ascending key: risk descending, size descending, index ascending.
pub(crate) fn sort_key(
    &(f, size): &(Finding, u64),
) -> (
    std::cmp::Reverse<ContentRisk>,
    std::cmp::Reverse<u64>,
    usize,
) {
    (std::cmp::Reverse(f.risk), std::cmp::Reverse(size), f.index)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Video,
    Audio,
    Companion,
    Program,
    Script,
    Shortcut,
    UrlShortcut,
    Archive,
    Other,
}

/// Extensions that a fake double extension imitates.
fn is_decoy_ext(ext: &str) -> bool {
    with_lower(ext, |e| {
        matches!(
            e,
            b"mkv"
                | b"mp4"
                | b"avi"
                | b"mov"
                | b"wmv"
                | b"m4v"
                | b"mpg"
                | b"mpeg"
                | b"webm"
                | b"mp3"
                | b"flac"
                | b"pdf"
                | b"doc"
                | b"docx"
                | b"txt"
                | b"jpg"
                | b"png"
        )
    })
    .unwrap_or(false)
}

fn kind_of_ext(ext: &str) -> Kind {
    with_lower(ext, |e| match e {
        b"mkv" | b"mp4" | b"avi" | b"mov" | b"wmv" | b"m4v" | b"ts" | b"m2ts" | b"webm"
        | b"mpg" | b"mpeg" | b"flv" => Kind::Video,
        b"mp3" | b"flac" | b"m4a" | b"aac" | b"ogg" | b"opus" | b"wav" => Kind::Audio,
        b"srt" | b"ass" | b"ssa" | b"sub" | b"idx" | b"sup" | b"nfo" | b"txt" | b"jpg"
        | b"jpeg" | b"png" | b"sfv" | b"md5" | b"cue" | b"log" => Kind::Companion,
        b"exe" | b"scr" | b"pif" | b"cpl" | b"msi" | b"msix" | b"appx" | b"hta" | b"jar"
        | b"reg" | b"wsf" | b"wsh" | b"vbe" | b"jse" | b"pkg" => Kind::Program,
        b"bat" | b"cmd" | b"ps1" | b"vbs" | b"js" | b"sh" | b"command" => Kind::Script,
        b"lnk" | b"scf" => Kind::Shortcut,
        b"url" => Kind::UrlShortcut,
        b"zip" | b"rar" | b"7z" | b"arj" | b"iso" | b"img" | b"dmg" => Kind::Archive,
        _ => Kind::Other,
    })
    .unwrap_or(Kind::Other)
}

/// Runs `f` on the ASCII-lowercased extension, or returns `None` when it is too long to match
/// anything. Uses a stack buffer.
fn with_lower<R>(ext: &str, f: impl FnOnce(&[u8]) -> R) -> Option<R> {
    let bytes = ext.as_bytes();
    let mut buf = [0u8; 8];
    let dst = buf.get_mut(..bytes.len())?;
    dst.copy_from_slice(bytes);
    dst.make_ascii_lowercase();
    Some(f(dst))
}

/// Windows ignores trailing dots and spaces in file names.
fn trim_tail(s: &str) -> &str {
    s.trim_end_matches(|c: char| c == '.' || c.is_whitespace())
}

/// Splits `stem.ext` after trimming the tail. The extension is empty without a dot.
fn split_ext(component: &str) -> (&str, &str) {
    let t = trim_tail(component);
    match t.rfind('.') {
        Some(i) => (&t[..i], &t[i + 1..]),
        None => (t, ""),
    }
}

fn ends_with_ci(s: &str, suffix: &str) -> bool {
    let (s, suffix) = (s.as_bytes(), suffix.as_bytes());
    s.len() >= suffix.len() && s[s.len() - suffix.len()..].eq_ignore_ascii_case(suffix)
}

fn contains_ci(haystack: &str, needle: &str) -> bool {
    let n = needle.len();
    n != 0
        && haystack
            .as_bytes()
            .windows(n)
            .any(|w| w.eq_ignore_ascii_case(needle.as_bytes()))
}

/// Bidirectional embedding, override and isolate controls.
fn is_bidi_control(c: char) -> bool {
    matches!(c, '\u{202A}'..='\u{202E}' | '\u{2066}'..='\u{2069}')
}

/// Directional marks and zero-width characters. Legitimate in Persian, Indic and emoji text.
fn is_invisible_mark(c: char) -> bool {
    matches!(c, '\u{200B}'..='\u{200F}' | '\u{061C}' | '\u{FEFF}')
}

/// Whether the torrent name looks like a scene or P2P release.
/// Makes directional and zero-width characters visible for display. Keep the original
/// path for any operation that identifies a file on disk.
#[must_use]
pub fn display_path(path: &str) -> std::borrow::Cow<'_, str> {
    use std::fmt::Write as _;

    if !path
        .chars()
        .any(|c| is_bidi_control(c) || is_invisible_mark(c))
    {
        return path.into();
    }
    let mut display = String::new();
    for c in path.chars() {
        if is_bidi_control(c) || is_invisible_mark(c) {
            let _ = write!(display, "⟨U+{:04X}⟩", u32::from(c));
        } else {
            display.push(c);
        }
    }
    display.into()
}

fn release_like(name: &str) -> bool {
    const TOKENS: [&str; 13] = [
        "480p", "720p", "1080p", "2160p", "webrip", "web-dl", "bluray", "blu-ray", "brrip", "hdtv",
        "x264", "x265", "hevc",
    ];
    if TOKENS.iter().any(|t| contains_ci(name, t)) {
        return true;
    }
    // S01E02 style episode markers.
    let b = name.as_bytes();
    b.iter().enumerate().any(|(i, c)| {
        if !c.eq_ignore_ascii_case(&b's') {
            return false;
        }
        let mut j = i + 1;
        let digits = |j: &mut usize| {
            let start = *j;
            while *j < b.len() && *j - start < 2 && b[*j].is_ascii_digit() {
                *j += 1;
            }
            *j > start
        };
        digits(&mut j) && b.get(j).is_some_and(|c| c.eq_ignore_ascii_case(&b'e')) && {
            j += 1;
            digits(&mut j)
        }
    })
}

struct Analysis {
    kind: Kind,
    double_ext: bool,
    bidi: bool,
    invisible: bool,
    in_bdmv: bool,
    installer_name: bool,
}

fn analyse(path: &[String]) -> Analysis {
    let mut a = Analysis {
        kind: Kind::Other,
        double_ext: false,
        bidi: false,
        invisible: false,
        in_bdmv: false,
        installer_name: false,
    };
    let mut bundle = false;
    for (i, c) in path.iter().enumerate() {
        a.bidi |= c.chars().any(is_bidi_control);
        a.invisible |= c.chars().any(is_invisible_mark);
        bundle |= ends_with_ci(trim_tail(c), ".app");
        if i + 1 < path.len() && c.eq_ignore_ascii_case("BDMV") {
            a.in_bdmv = true;
        }
    }
    if let Some(last) = path.last() {
        let (stem, ext) = split_ext(last);
        a.kind = kind_of_ext(ext);
        a.installer_name = ["codec", "player", "setup", "install"]
            .iter()
            .any(|t| contains_ci(last, t));
        // Blu-ray BD-J applications are `.jar` files under `BDMV/`.
        a.in_bdmv &= ext.eq_ignore_ascii_case("jar");
        if matches!(
            a.kind,
            Kind::Program | Kind::Script | Kind::Shortcut | Kind::UrlShortcut
        ) {
            a.double_ext = is_decoy_ext(split_ext(stem).1);
        }
    }
    if bundle {
        a.kind = Kind::Program;
    }
    // Invisible marks only matter when the file can be run.
    a.invisible &= matches!(
        a.kind,
        Kind::Program | Kind::Script | Kind::Shortcut | Kind::UrlShortcut
    );
    a
}

/// One pass to profile the torrent, one to classify. Calls `sink(finding, size)` once per
/// flagged file in index order and returns the profile.
fn run<'a>(
    name: &str,
    files: impl Iterator<Item = ContentFile<'a>> + Clone,
    sink: &mut dyn FnMut(Finding, u64),
) -> ContentProfile {
    let live = files.filter(|f| !f.pad && !f.symlink);
    let (mut total, mut media, mut soft) = (0u128, 0u128, 0u128);
    let mut media_files = false;
    // Largest non-empty file; the lowest index wins ties.
    let mut largest: Option<(u64, usize, Kind)> = None;
    for f in live.clone() {
        let kind = analyse(f.path).kind;
        let len = u128::from(f.length);
        total = total.saturating_add(len);
        match kind {
            Kind::Video | Kind::Audio => {
                media = media.saturating_add(len);
                media_files = true;
            }
            Kind::Program | Kind::Archive => soft = soft.saturating_add(len),
            _ => {}
        }
        if f.length > 0 && largest.is_none_or(|(l, ..)| f.length > l) {
            largest = Some((f.length, f.index, kind));
        }
    }
    let media_dominant = total > 0 && media.saturating_mul(2) >= total;
    let by_name = !media_dominant && release_like(name);
    let profile = if media_dominant || by_name {
        ContentProfile::Media
    } else if !media_files && soft.saturating_mul(2) > total {
        ContentProfile::Software
    } else if media_files {
        ContentProfile::Mixed
    } else {
        ContentProfile::Other
    };
    let is_media = profile == ContentProfile::Media;
    for f in live {
        let a = analyse(f.path);
        let verdict = if a.bidi || a.invisible {
            Some((Reason::SpoofedName, ContentRisk::Danger))
        } else if a.double_ext {
            Some((Reason::DoubleExtension, ContentRisk::Danger))
        } else if a.kind == Kind::Shortcut {
            Some((Reason::Shortcut, ContentRisk::Danger))
        } else if a.kind == Kind::UrlShortcut {
            Some((Reason::Shortcut, ContentRisk::Caution))
        } else if !is_media {
            None
        } else {
            let is_largest = by_name && largest.is_some_and(|(_, i, _)| i == f.index);
            match a.kind {
                Kind::Program if a.in_bdmv => None,
                Kind::Program if a.installer_name => {
                    Some((Reason::InstallerNextToMedia, ContentRisk::Danger))
                }
                Kind::Program if is_largest => {
                    Some((Reason::NotMediaDespiteName, ContentRisk::Danger))
                }
                Kind::Program => Some((Reason::ProgramInMedia, ContentRisk::Danger)),
                Kind::Script => Some((Reason::ScriptInMedia, ContentRisk::Caution)),
                Kind::Archive if is_largest => {
                    Some((Reason::NotMediaDespiteName, ContentRisk::Caution))
                }
                _ => None,
            }
        };
        if let Some((reason, risk)) = verdict {
            sink(
                Finding {
                    index: f.index,
                    reason,
                    risk,
                },
                f.length,
            );
        }
    }
    profile
}

#[cfg(test)]
pub(crate) fn all_findings(name: &str, files: &[ContentFile<'_>]) -> Vec<(Finding, u64)> {
    let mut out = Vec::new();
    run(name, files.iter().copied(), &mut |f, s| out.push((f, s)));
    out
}
