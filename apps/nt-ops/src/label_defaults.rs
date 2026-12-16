//! Application-owned label defaults and destination selection at add time.

use std::collections::HashSet;
use std::fmt;
use std::path::{Path, PathBuf};

use nt_api::labels::normalize_labels;
use serde::{Deserialize, Serialize};

use crate::{Error, Result};

const MAX_DEFINITIONS: usize = 128;
const MAX_DEFINITION_BYTES: usize = 64 * 1024;

/// A torrent label and its optional default final download directory.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LabelDefinition {
    /// Label to match, case-insensitively.
    pub name: String,
    /// Absolute final download directory, if configured.
    #[serde(default)]
    pub download_dir: Option<PathBuf>,
}

/// Why a label definition's folder failed syntax validation.
#[derive(Debug)]
pub enum LabelFolderError {
    /// There is no folder path.
    Empty,
    /// The folder path contains a NUL character.
    ContainsNul,
    /// The folder path is relative.
    NotAbsolute,
}

impl fmt::Display for LabelFolderError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Empty => "No download folder given.",
            Self::ContainsNul => "The download folder contains a NUL character.",
            Self::NotAbsolute => "A label download folder must be an absolute path.",
        })
    }
}

/// Why a list of label definitions is invalid.
#[derive(Debug)]
pub enum LabelDefinitionsError {
    /// A specific label's folder failed syntax validation.
    Folder {
        /// Name of the label with the invalid folder.
        label: String,
        /// Reason the path is invalid.
        reason: LabelFolderError,
    },
    /// The names or size of the list are invalid.
    Other(Error),
}

impl fmt::Display for LabelDefinitionsError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Folder { reason, .. } => reason.fmt(f),
            Self::Other(error) => error.fmt(f),
        }
    }
}

impl std::error::Error for LabelDefinitionsError {}

/// Checks the size, names and path syntax of an application's definitions without filesystem I/O.
///
/// # Errors
/// A limit is exceeded, a name is invalid or duplicated, or a folder path is malformed.
pub fn validate_label_definitions(definitions: &[LabelDefinition]) -> Result<()> {
    validate_label_definitions_detailed(definitions).map_err(|error| match error {
        LabelDefinitionsError::Folder { reason, .. } => Error::new(reason.to_string()),
        LabelDefinitionsError::Other(error) => error,
    })
}

/// Checks label definitions, identifying the label when its folder fails validation.
///
/// # Errors
/// A limit is exceeded, a name is invalid or duplicated, or a folder path is malformed.
pub fn validate_label_definitions_detailed(
    definitions: &[LabelDefinition],
) -> std::result::Result<(), LabelDefinitionsError> {
    if definitions.len() > MAX_DEFINITIONS {
        return Err(LabelDefinitionsError::Other(Error::new(
            "At most 128 label definitions are allowed.",
        )));
    }
    let mut remaining = MAX_DEFINITION_BYTES;
    let mut seen = HashSet::with_capacity(definitions.len());
    for definition in definitions {
        let path = definition.download_dir.as_deref();
        let path_len = path.map_or(0, |path| path.as_os_str().len());
        remaining = remaining
            .checked_sub(definition.name.len())
            .and_then(|bytes| bytes.checked_sub(path_len))
            .ok_or_else(|| {
                LabelDefinitionsError::Other(Error::new("Label definitions exceed 64 KiB."))
            })?;
        normalize_labels(vec![definition.name.clone()])
            .map_err(|error| LabelDefinitionsError::Other(error.into()))?;
        if !seen.insert(definition.name.to_lowercase()) {
            return Err(LabelDefinitionsError::Other(Error::new(
                "Duplicate label definition name.",
            )));
        }
        if let Some(path) = path {
            validate_destination(path)
                .and_then(|()| {
                    path.is_absolute()
                        .then_some(())
                        .ok_or(LabelFolderError::NotAbsolute)
                })
                .map_err(|reason| LabelDefinitionsError::Folder {
                    label: definition.name.clone(),
                    reason,
                })?;
        }
    }
    Ok(())
}

/// The setting that supplied the final destination of a new torrent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DestinationSource {
    /// The caller supplied a path.
    Explicit,
    /// The first matching label with a configured folder supplied the path.
    Label,
    /// The application's general download directory supplied the path.
    Default,
}

/// The selected final directory and the normalized labels to assign on add.
#[derive(Debug, PartialEq, Eq)]
pub struct AddDestination {
    /// Final directory before host-specific filesystem and scope checks.
    pub save_path: PathBuf,
    /// Normalized labels in input order.
    pub labels: Vec<String>,
    /// Where the final directory came from.
    pub source: DestinationSource,
}

/// Selects an explicit folder, the first mapped torrent label, or the general default, in order.
/// Definitions are expected to have been validated by the settings owner.
///
/// # Errors
/// A torrent label is invalid or the selected folder is empty or malformed.
pub fn resolve_add_destination(
    explicit: Option<PathBuf>,
    labels: Vec<String>,
    definitions: &[LabelDefinition],
    default_dir: &Path,
) -> Result<AddDestination> {
    let labels = normalize_labels(labels)?;
    let (save_path, source) = if let Some(path) = explicit {
        (path, DestinationSource::Explicit)
    } else {
        let mapped = labels.iter().find_map(|label| {
            let key = label.to_lowercase();
            definitions
                .iter()
                .find(|definition| definition.name.to_lowercase() == key)
                .and_then(|definition| definition.download_dir.as_deref())
        });
        let (path, source) = mapped.map_or((default_dir, DestinationSource::Default), |path| {
            (path, DestinationSource::Label)
        });
        (path.to_path_buf(), source)
    };
    validate_destination(&save_path).map_err(|error| Error::new(error.to_string()))?;
    Ok(AddDestination {
        save_path,
        labels,
        source,
    })
}

fn validate_destination(path: &Path) -> std::result::Result<(), LabelFolderError> {
    if path.as_os_str().is_empty() {
        return Err(LabelFolderError::Empty);
    }
    if path.as_os_str().as_encoded_bytes().contains(&0) {
        return Err(LabelFolderError::ContainsNul);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn definition(name: &str, download_dir: Option<PathBuf>) -> LabelDefinition {
        LabelDefinition {
            name: name.into(),
            download_dir,
        }
    }

    #[test]
    fn explicit_path_wins_over_label_and_default() {
        let definitions = [definition("TV", Some("selected".into()))];
        let resolve = |explicit| {
            resolve_add_destination(
                explicit,
                vec!["TV".into()],
                &definitions,
                Path::new("default"),
            )
        };
        let chosen = resolve(Some("manual".into())).unwrap();
        assert_eq!(chosen.save_path, Path::new("manual"));
        assert_eq!(chosen.source, DestinationSource::Explicit);
        assert_eq!(chosen.labels, ["TV"]);
        assert!(resolve(Some(PathBuf::new())).is_err());
        assert!(resolve(Some("invalid\0dir".into())).is_err());
    }

    #[test]
    fn first_mapped_label_wins_in_input_order() {
        let definitions = [
            definition("Movies", Some("movies".into())),
            definition("ÄTV", Some("tv".into())),
            definition("archive", None),
        ];
        let chosen = resolve_add_destination(
            None,
            ["unknown", "Archive", "ätv", "ÄTV", "Movies"]
                .map(str::to_owned)
                .into(),
            &definitions,
            Path::new("default"),
        )
        .unwrap();
        assert_eq!(chosen.save_path, Path::new("tv"));
        assert_eq!(chosen.source, DestinationSource::Label);
        assert_eq!(chosen.labels, ["unknown", "Archive", "ätv", "Movies"]);

        let chosen = resolve_add_destination(
            None,
            vec!["Archive".into()],
            &definitions,
            Path::new("default"),
        )
        .unwrap();
        assert_eq!(chosen.save_path, Path::new("default"));
        assert_eq!(chosen.source, DestinationSource::Default);
    }

    #[test]
    fn rejects_duplicate_invalid_and_oversized_definitions() {
        let absolute = std::env::temp_dir();
        let at_limit: Vec<_> = (0..MAX_DEFINITIONS)
            .map(|index| definition(&index.to_string(), None))
            .collect();
        assert!(validate_label_definitions(&at_limit).is_ok());
        for invalid in [
            vec![definition("ÄTV", None), definition("ätv", None)],
            vec![definition("", None)],
            vec![definition("with,comma", None)],
            vec![definition("TV", Some("relative".into()))],
            vec![definition("TV", Some(PathBuf::new()))],
            vec![definition("TV", Some(absolute.join("path\0name")))],
            vec![definition(
                "TV",
                Some(absolute.join("x".repeat(MAX_DEFINITION_BYTES))),
            )],
            at_limit
                .into_iter()
                .chain([definition("extra", None)])
                .collect(),
        ] {
            assert!(validate_label_definitions(&invalid).is_err());
        }
    }
}
