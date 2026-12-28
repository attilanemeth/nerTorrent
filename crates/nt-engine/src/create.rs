//! Creating a `.torrent` from a file or folder (blocking; run on a std/blocking thread).
//!
//! This does not need a running [`Engine`](crate::Engine). To seed the result, add the written
//! file with [`Command::AddTorrent`](nt_api::command::Command::AddTorrent) and a `save_path`
//! of the source's parent directory.

use std::io::Write as _;
use std::path::{Path, PathBuf};

use nt_metainfo::Magnet;
use nt_metainfo::builder::{BuildOptions as MetainfoOptions, PieceSize, TorrentFormat};
use nt_storage::create::{BuildError, BuildInput, BuildOptions, CancellationToken, build_torrent};
use serde::{Deserialize, Serialize};

pub use nt_storage::create::BuildProgress as CreateProgress;

/// A shared cancellation signal.
#[derive(Debug, Clone, Default)]
pub struct CancelToken(CancellationToken);

impl CancelToken {
    /// Stops the build; [`create_torrent`] then returns [`CreateError::Cancelled`].
    pub fn cancel(&self) {
        self.0.cancel();
    }
}

/// BitTorrent protocol version of the new torrent.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CreateFormat {
    /// BitTorrent v1 (SHA-1 pieces); readable by every client.
    V1,
    /// BitTorrent v2 (BEP 52, SHA-256 merkle trees).
    V2,
    /// Both v1 and v2 in one file; the default.
    #[default]
    Hybrid,
}

/// Input of [`create_torrent`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CreateOptions {
    /// File or folder to share.
    pub source: PathBuf,
    /// Where to write the `.torrent` file (must not be inside `source`).
    pub output: PathBuf,
    /// Protocol version.
    #[serde(default)]
    pub format: CreateFormat,
    /// Piece size in bytes; `None` chooses from the total size.
    #[serde(default)]
    pub piece_size: Option<u32>,
    /// Announce tiers.
    #[serde(default)]
    pub trackers: Vec<Vec<String>>,
    /// Web seed URLs (BEP 19).
    #[serde(default)]
    pub web_seeds: Vec<String>,
    /// Free-text comment stored in the metainfo.
    #[serde(default)]
    pub comment: Option<String>,
    /// Mark the torrent private (BEP 27): peers only from its trackers.
    #[serde(default)]
    pub private: bool,
    /// Replace `output` if it already exists.
    #[serde(default)]
    pub overwrite: bool,
}

/// Result of a successful [`create_torrent`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Created {
    /// The written `.torrent` file.
    pub output: PathBuf,
    /// The torrent's name (the source's file or folder name).
    pub name: String,
    /// Payload size in bytes.
    pub total_bytes: u64,
    /// A `magnet:` link for the new torrent.
    pub magnet: String,
}

/// Why [`create_torrent`] failed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CreateError {
    /// The [`CancelToken`] was triggered.
    Cancelled,
    /// Any other failure, with a message for the user.
    Failed(String),
}

impl std::fmt::Display for CreateError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Cancelled => f.write_str("cancelled"),
            Self::Failed(m) => f.write_str(m),
        }
    }
}

impl std::error::Error for CreateError {}

/// Splits user text into tiers: one URL per line, a blank line starts a new tier.
#[must_use]
pub fn parse_tiers(text: &str) -> Vec<Vec<String>> {
    let mut tiers = Vec::new();
    let mut cur: Vec<String> = Vec::new();
    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() {
            if !cur.is_empty() {
                tiers.push(std::mem::take(&mut cur));
            }
        } else {
            cur.push(line.to_owned());
        }
    }
    if !cur.is_empty() {
        tiers.push(cur);
    }
    tiers
}

pub(crate) fn unix_now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_secs()).unwrap_or(i64::MAX))
}

fn fail<E: std::fmt::Display>(e: E) -> CreateError {
    CreateError::Failed(e.to_string())
}

/// Builds the torrent and writes it. The output is only created once the build succeeded.
///
/// # Errors
/// [`CreateError::Cancelled`] when the token trips, otherwise a message.
pub fn create_torrent(
    opts: &CreateOptions,
    cancel: &CancelToken,
    progress: impl FnMut(CreateProgress),
) -> Result<Created, CreateError> {
    if opts.output.exists() && !opts.overwrite {
        return Err(CreateError::Failed(format!(
            "{} already exists",
            opts.output.display()
        )));
    }
    let input = std::fs::canonicalize(&opts.source)
        .map_err(|e| CreateError::Failed(format!("{}: {e}", opts.source.display())))?;
    if let Ok(out) = std::fs::canonicalize(&opts.output)
        && out.starts_with(&input)
    {
        return Err(CreateError::Failed(
            "the output file is inside the source".into(),
        ));
    }
    let options = BuildOptions {
        metainfo: MetainfoOptions {
            format: match opts.format {
                CreateFormat::V1 => TorrentFormat::V1,
                CreateFormat::V2 => TorrentFormat::V2,
                CreateFormat::Hybrid => TorrentFormat::Hybrid,
            },
            piece_size: opts.piece_size.map_or(PieceSize::Auto, PieceSize::Bytes),
            announce_list: opts.trackers.clone(),
            url_list: opts.web_seeds.clone(),
            private: opts.private,
            comment: opts.comment.clone().filter(|c| !c.is_empty()),
            created_by: Some(format!("nertorrent {}", env!("CARGO_PKG_VERSION"))),
            creation_date: Some(unix_now()),
            ..MetainfoOptions::default()
        },
        ..BuildOptions::default()
    };
    let created = build_torrent(BuildInput::Path(input), options, &cancel.0, progress).map_err(
        |e| match e {
            BuildError::Cancelled => CreateError::Cancelled,
            e => fail(e),
        },
    )?;
    if cancel.0.is_cancelled() {
        return Err(CreateError::Cancelled);
    }
    write_output(&opts.output, created.torrent.bytes(), opts.overwrite)?;
    let meta = created.torrent.metainfo;
    Ok(Created {
        output: opts.output.clone(),
        total_bytes: meta.content_length(),
        magnet: Magnet {
            info_hash: meta.info_hash,
            display_name: Some(meta.name.clone()),
            trackers: meta.trackers.iter().flatten().cloned().collect(),
            web_seeds: meta.url_list.clone(),
            peers: Vec::new(),
            select_only: Vec::new(),
        }
        .to_uri(),
        name: meta.name,
    })
}

fn write_output(path: &Path, bytes: &[u8], overwrite: bool) -> Result<(), CreateError> {
    let err = |e: std::io::Error| CreateError::Failed(format!("{}: {e}", path.display()));
    if overwrite {
        crate::store::write_atomic(path, bytes).map_err(err)
    } else {
        // Open (and create) the parent chain before the file exists so a just-created
        // directory is committed before the new name is published into it.
        let directory = crate::store::open_parent_for_output(path).map_err(err)?;
        let mut f = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(path)
            .map_err(err)?;
        f.write_all(bytes).map_err(|e| {
            let _ = std::fs::remove_file(path);
            err(e)
        })?;
        f.sync_all().map_err(|e| {
            let _ = std::fs::remove_file(path);
            err(e)
        })?;
        directory.sync_entries().map_err(err)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tiers_split_on_blank_lines() {
        let t = parse_tiers(" udp://a \nudp://b\n\n\nhttp://c\n");
        assert_eq!(t, vec![vec!["udp://a", "udp://b"], vec!["http://c"]]);
        assert!(parse_tiers("  \n").is_empty());
    }

    #[test]
    fn creates_and_refuses_to_overwrite() {
        let dir = tempfile::tempdir().unwrap();
        let src = dir.path().join("payload");
        std::fs::create_dir(&src).unwrap();
        std::fs::write(src.join("a.bin"), vec![7u8; 70_000]).unwrap();
        let out = dir.path().join("payload.torrent");
        let opts = CreateOptions {
            source: src,
            output: out.clone(),
            format: CreateFormat::V1,
            piece_size: Some(16 * 1024),
            trackers: vec![vec!["http://t.invalid/announce".into()]],
            web_seeds: vec![],
            comment: Some("hi".into()),
            private: false,
            overwrite: false,
        };
        let mut last = 0;
        let c = create_torrent(&opts, &CancelToken::default(), |p| last = p.bytes_hashed).unwrap();
        assert_eq!(c.name, "payload");
        assert_eq!(c.total_bytes, 70_000);
        assert_eq!(last, 70_000);
        assert!(c.magnet.starts_with("magnet:?xt=urn:btih:"));
        assert!(nt_metainfo::Metainfo::from_bytes(&std::fs::read(&out).unwrap()).is_ok());
        assert!(create_torrent(&opts, &CancelToken::default(), |_| {}).is_err());
    }
}
