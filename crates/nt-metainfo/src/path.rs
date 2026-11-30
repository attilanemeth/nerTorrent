//! Path component sanitisation: output is safe to join onto a download directory on
//! Linux, macOS and Windows.

use caseless::Caseless;
use unicode_normalization::UnicodeNormalization;

use crate::error::PathError;

/// Maximum raw and sanitised length of one path component in bytes.
pub const MAX_COMPONENT_LEN: usize = 255;

const RESERVED: [&str; 7] = ["CON", "PRN", "AUX", "NUL", "CONIN$", "CONOUT$", "CLOCK$"];

fn is_reserved_device(stem: &str) -> bool {
    let stem = stem.trim_end();
    if RESERVED.iter().any(|name| stem.eq_ignore_ascii_case(name)) {
        return true;
    }
    stem.split_at_checked(3).is_some_and(|(prefix, digit)| {
        (prefix.eq_ignore_ascii_case("COM") || prefix.eq_ignore_ascii_case("LPT"))
            && matches!(
                digit,
                "1" | "2" | "3" | "4" | "5" | "6" | "7" | "8" | "9" | "¹" | "²" | "³"
            )
    })
}

/// Canonical caseless comparison key for a single path component, in NFC.
/// Pass the on-disk spelling, after sanitisation for torrent-controlled names.
#[must_use]
pub fn component_key(component: &str) -> String {
    if component.is_ascii() {
        return component.to_ascii_lowercase();
    }
    component.chars().nfd().default_case_fold().nfc().collect()
}

/// Checks if a UTF-8 component can be used on disk without sanitisation.
#[must_use]
pub fn is_sanitized_component(component: &str) -> bool {
    !component.is_empty()
        && component.len() <= MAX_COMPONENT_LEN
        && !component.ends_with(['.', ' '])
        && !component.chars().any(|c| {
            c.is_control() || matches!(c, '/' | '\\' | '<' | '>' | ':' | '"' | '|' | '?' | '*')
        })
        && !is_reserved_device(component.split('.').next().unwrap_or(component))
}

/// Finds conflicting paths in a list of sanitised file paths, returning their input indices.
/// Shared directories must use the same spelling throughout the layout.
#[must_use]
pub fn find_conflict(paths: &[Vec<&str>]) -> Option<(usize, usize)> {
    if paths.len() < 2 {
        return None;
    }
    let mut keys: Vec<_> = paths
        .iter()
        .enumerate()
        .map(|(index, path)| {
            (
                path.iter()
                    .map(|component| component_key(component))
                    .collect::<Vec<_>>(),
                index,
            )
        })
        .collect();
    keys.sort_unstable();
    keys.windows(2).find_map(|pair| {
        let [(left, a), (right, b)] = pair else {
            return None;
        };
        let common = left.iter().zip(right).take_while(|(l, r)| l == r).count();
        (common == left.len() || paths[*a][..common] != paths[*b][..common]).then_some((*a, *b))
    })
}

/// Sanitises one path component.
///
/// Rejects empty names, `.`/`..`, separators (`/`, `\`) and NUL. Replaces control characters
/// and Windows-reserved characters (`<>:"|?*`) with `_`, strips trailing dots and spaces
/// (Windows), and prefixes reserved device names (`CON`, `NUL`, `COM1`, ...) with `_`.
pub(crate) fn sanitize_component(raw: &[u8]) -> Result<String, PathError> {
    if raw.len() > MAX_COMPONENT_LEN {
        return Err(PathError::TooLong);
    }
    let s = String::from_utf8_lossy(raw);
    if s == "." || s == ".." {
        return Err(PathError::Traversal);
    }
    if s.contains(['/', '\\', '\0']) {
        return Err(PathError::Separator);
    }
    let replaced: String = s
        .chars()
        .map(|c| {
            if c.is_control() || matches!(c, '<' | '>' | ':' | '"' | '|' | '?' | '*') {
                '_'
            } else {
                c
            }
        })
        .collect();
    let trimmed = replaced.trim_end_matches(['.', ' ']);
    if trimmed.is_empty() {
        return Err(PathError::Empty);
    }
    let stem = trimmed.split('.').next().unwrap_or(trimmed);
    let out = if is_reserved_device(stem) {
        format!("_{trimmed}")
    } else {
        trimmed.to_owned()
    };
    if out.len() > MAX_COMPONENT_LEN {
        return Err(PathError::TooLong);
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[test]
    fn rejects_unsafe() {
        assert_eq!(sanitize_component(b".."), Err(PathError::Traversal));
        assert_eq!(sanitize_component(b"."), Err(PathError::Traversal));
        assert_eq!(sanitize_component(b""), Err(PathError::Empty));
        assert_eq!(sanitize_component(b"a/b"), Err(PathError::Separator));
        assert_eq!(sanitize_component(b"a\\b"), Err(PathError::Separator));
        assert_eq!(sanitize_component(b"a\0b"), Err(PathError::Separator));
        assert_eq!(sanitize_component(b"..."), Err(PathError::Empty));
        assert_eq!(sanitize_component(&[b'a'; 300]), Err(PathError::TooLong));
    }

    #[test]
    fn rewrites_windows_hazards() {
        assert_eq!(sanitize_component(b"a:b?.txt").unwrap(), "a_b_.txt");
        assert_eq!(sanitize_component(b"file. . ").unwrap(), "file");
        assert_eq!(sanitize_component(b"CON").unwrap(), "_CON");
        assert_eq!(sanitize_component(b"nul.txt").unwrap(), "_nul.txt");
        assert_eq!(sanitize_component(b"com3").unwrap(), "_com3");
        assert_eq!(sanitize_component(b"com0").unwrap(), "com0");
        assert_eq!(sanitize_component(b"console").unwrap(), "console");
        assert_eq!(sanitize_component(b".pad").unwrap(), ".pad");
        assert_eq!(sanitize_component(b"a\x01b").unwrap(), "a_b");
    }

    #[test]
    fn rewrites_extended_windows_device_names_and_suffixes() {
        for device in [
            "COM¹", "com²", "Com³", "LPT¹", "lpt²", "LpT³", "CONIN$", "conout$", "Clock$",
        ] {
            let raw = format!("{device}.log. ");
            let sanitized = sanitize_component(raw.as_bytes()).unwrap();
            assert_eq!(sanitized, format!("_{device}.log"));
            assert!(!is_sanitized_component(device));
        }
    }

    #[test]
    fn raw_and_sanitised_component_length_cap() {
        for len in [
            MAX_COMPONENT_LEN - 1,
            MAX_COMPONENT_LEN,
            MAX_COMPONENT_LEN + 1,
        ] {
            assert_eq!(
                sanitize_component(&vec![b'a'; len]).is_ok(),
                len <= MAX_COMPONENT_LEN
            );
        }
        let mut would_trim = vec![b'a'];
        would_trim.resize(MAX_COMPONENT_LEN + 1, b'.');
        assert_eq!(sanitize_component(&would_trim), Err(PathError::TooLong));
        assert!(sanitize_component(&[0xff; MAX_COMPONENT_LEN / 3]).is_ok());
        assert_eq!(
            sanitize_component(&[0xff; MAX_COMPONENT_LEN / 3 + 1]),
            Err(PathError::TooLong)
        );
    }

    proptest! {
        #[test]
        fn output_is_always_safe(raw in proptest::collection::vec(any::<u8>(), 0..64)) {
            if let Ok(s) = sanitize_component(&raw) {
                prop_assert!(!s.is_empty());
                prop_assert!(s != "." && s != "..");
                prop_assert!(!s.contains(['/', '\\', '\0', ':', '*', '?', '"', '<', '>', '|']));
                prop_assert!(!s.ends_with(['.', ' ']));
                prop_assert!(!s.chars().any(char::is_control));
                prop_assert!(is_sanitized_component(&s));
            }
        }

        #[test]
        fn normalized_path_prefixes_conflict_in_both_orders(stem in "[a-z]{1,20}", leaf in "[a-z]{1,20}") {
            let composed = format!("{stem}É");
            let decomposed = format!("{}e\u{301}", stem.to_ascii_uppercase());
            let short = vec![composed.as_str()];
            let long = vec![decomposed.as_str(), leaf.as_str()];
            let neighbour = format!("{composed}-other");
            prop_assert_eq!(component_key(&composed), component_key(&decomposed));
            prop_assert_eq!(find_conflict(&[short.clone(), vec![&neighbour], long.clone()]), Some((0, 2)));
            prop_assert_eq!(find_conflict(&[long, short]), Some((1, 0)));
        }
    }
}
