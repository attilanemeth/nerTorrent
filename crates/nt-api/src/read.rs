//! Runtime-independent modes and errors for verified file readers.

use std::{fmt, num::NonZeroU64};

use serde::{Deserialize, Serialize};

/// How a verified reader waits for missing pieces.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReadMode {
    /// Use the torrent's normal download order. A passive reader never resumes a torrent.
    Passive,
    /// Prioritize the reader's current piece and a bounded read-ahead window.
    ///
    /// Opening or seeking in this mode can resume a user-paused torrent, subject to the
    /// normal download queue. The resume is persistent and survives the reader.
    Playback {
        /// Playback data rate used to size the window and assign piece deadlines.
        bytes_per_sec: NonZeroU64,
    },
}

/// Why a verified file could not be opened or read.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReadError {
    /// The torrent is unknown or is being removed.
    NotFound,
    /// The torrent's metainfo is not available yet.
    NoMetadata,
    /// The file index is invalid or identifies a padding or symlink entry.
    InvalidFile,
    /// The selected range lies outside the file.
    InvalidRange,
    /// The file is skipped in the applied selection.
    Skipped,
    /// The required piece is missing and the torrent is user-paused.
    Paused,
    /// The required piece is missing and a passive reader's torrent is queued.
    Queued,
    /// Reader capacity is exhausted or the torrent is temporarily unavailable for opening.
    Busy,
    /// The torrent's storage is unavailable or the read no longer belongs to its binding.
    StorageUnavailable,
    /// The read failed, including a short disk read.
    Io,
    /// An explicit streaming command displaced the automatic playback window.
    Superseded,
    /// The torrent actor is no longer running.
    Stopped,
    /// The engine is shutting down or has stopped.
    EngineStopped,
}

impl fmt::Display for ReadError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::NotFound => "torrent not found",
            Self::NoMetadata => "torrent metadata is not available",
            Self::InvalidFile => "invalid file for a verified read",
            Self::InvalidRange => "byte range is outside the file",
            Self::Skipped => "file is skipped",
            Self::Paused => "torrent is paused",
            Self::Queued => "torrent is queued",
            Self::Busy => "verified reader is busy",
            Self::StorageUnavailable => "torrent storage is unavailable",
            Self::Io => "verified read failed",
            Self::Superseded => "playback window was superseded",
            Self::Stopped => "torrent has stopped",
            Self::EngineStopped => "engine has stopped",
        })
    }
}

impl std::error::Error for ReadError {}

#[cfg(test)]
mod tests {
    use super::{ReadError, ReadMode};

    #[test]
    fn read_modes_and_errors_use_the_runtime_independent_wire_names() {
        let playback = r#"{"playback":{"bytes_per_sec":524288}}"#;
        let mode: ReadMode = serde_json::from_str(playback).expect("playback mode");
        assert_eq!(
            serde_json::to_string(&mode).expect("serialized mode"),
            playback
        );
        assert!(serde_json::from_str::<ReadMode>(r#"{"playback":{"bytes_per_sec":0}}"#).is_err());
        assert_eq!(
            serde_json::to_string(&ReadError::StorageUnavailable).expect("serialized error"),
            r#""storage_unavailable""#
        );
        assert_eq!(ReadError::Io.to_string(), "verified read failed");
    }
}
