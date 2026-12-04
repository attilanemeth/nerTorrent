//! Validation of torrent labels, shared by every front end of the engine.

use crate::command::{CommandError, CommandErrorCode};

/// Most labels one torrent can carry.
pub const MAX_LABELS: usize = 32;
/// Longest label, in bytes of UTF-8.
pub const MAX_LABEL_BYTES: usize = 128;

fn invalid(message: String) -> CommandError {
    CommandError {
        code: CommandErrorCode::InvalidInput,
        message,
        existing_id: None,
    }
}

/// Checks a label list and removes duplicates.
///
/// At most [`MAX_LABELS`] labels may be given; each is 1 to [`MAX_LABEL_BYTES`] bytes, free of
/// control characters and of `,` (Transmission 4 forbids it, and clients join labels with it).
/// Labels that are equal ignoring case count as duplicates: the first spelling stays, and the
/// order of the first occurrences is kept.
///
/// # Errors
///
/// [`CommandErrorCode::InvalidInput`] when a rule is broken.
pub fn normalize_labels(labels: Vec<String>) -> Result<Vec<String>, CommandError> {
    if labels.len() > MAX_LABELS {
        return Err(invalid(format!("at most {MAX_LABELS} labels are allowed")));
    }
    let mut seen: Vec<String> = Vec::with_capacity(labels.len());
    let mut out = Vec::with_capacity(labels.len());
    for label in labels {
        if label.is_empty() || label.len() > MAX_LABEL_BYTES {
            return Err(invalid(format!(
                "a label must be 1 to {MAX_LABEL_BYTES} bytes long"
            )));
        }
        if label.chars().any(char::is_control) {
            return Err(invalid(
                "a label must not contain control characters".into(),
            ));
        }
        if label.contains(',') {
            return Err(invalid("a label must not contain a comma".into()));
        }
        let folded = label.to_lowercase();
        if !seen.contains(&folded) {
            seen.push(folded);
            out.push(label);
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    fn labels(items: &[&str]) -> Vec<String> {
        items.iter().map(|s| (*s).to_owned()).collect()
    }

    #[test]
    fn dedupes_ignoring_case_and_keeps_first_spelling_and_order() {
        let out = normalize_labels(labels(&["TV", "movies", "tv", "Movies", "ÄB", "äb"])).unwrap();
        assert_eq!(out, labels(&["TV", "movies", "ÄB"]));
    }

    #[test]
    fn accepts_empty_list_and_boundaries() {
        assert!(normalize_labels(Vec::new()).unwrap().is_empty());
        let longest = "é".repeat(MAX_LABEL_BYTES / 2);
        assert_eq!(longest.len(), MAX_LABEL_BYTES);
        assert_eq!(normalize_labels(vec![longest.clone()]).unwrap(), [longest]);
        let many: Vec<String> = (0..MAX_LABELS).map(|i| i.to_string()).collect();
        assert_eq!(normalize_labels(many.clone()).unwrap(), many);
    }

    #[test]
    fn rejects_bad_labels() {
        let too_many: Vec<String> = (0..=MAX_LABELS).map(|i| i.to_string()).collect();
        let cases = [
            too_many,
            labels(&[""]),
            vec!["a".repeat(MAX_LABEL_BYTES + 1)],
            labels(&["a,b"]),
            labels(&["tab\there"]),
            labels(&["nul\0"]),
            labels(&["line\nbreak"]),
            labels(&["del\u{7f}"]),
        ];
        for case in cases {
            let err = normalize_labels(case.clone()).unwrap_err();
            assert_eq!(err.code, CommandErrorCode::InvalidInput, "{case:?}");
        }
    }

    proptest! {
        #[test]
        fn output_is_a_unique_ordered_subsequence_of_the_input(
            input in proptest::collection::vec("[a-zA-Z]{1,4}", 0..=MAX_LABELS)
        ) {
            let out = normalize_labels(input.clone()).unwrap();
            // No two outputs are equal ignoring case.
            let folded: Vec<String> = out.iter().map(|l| l.to_lowercase()).collect();
            let mut unique = folded.clone();
            unique.sort();
            unique.dedup();
            prop_assert_eq!(unique.len(), folded.len());
            // Every input label is represented, and the first spelling won.
            for label in &input {
                let first = input.iter().find(|l| l.to_lowercase() == label.to_lowercase());
                prop_assert!(out.iter().any(|o| Some(o) == first));
            }
            // Order is that of the first occurrences, so the output is a subsequence.
            let mut rest = input.iter();
            for o in &out {
                prop_assert!(rest.any(|i| i == o));
            }
            // Idempotent.
            prop_assert_eq!(normalize_labels(out.clone()).unwrap(), out);
        }

        #[test]
        fn never_panics_on_arbitrary_text(
            input in proptest::collection::vec(".{0,200}", 0..40)
        ) {
            let _ = normalize_labels(input);
        }
    }
}
