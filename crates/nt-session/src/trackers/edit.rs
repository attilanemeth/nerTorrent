use std::collections::HashSet;

use url::Url;

/// Maximum number of configured URLs in an edited tracker list.
pub const MAX_EDITED_TRACKERS: usize = u32::BITS as usize;

/// Maximum UTF-8 bytes in one edited tracker URL.
pub const MAX_TRACKER_URL_BYTES: usize = 4096;

/// Validate edited tracker tiers. The empty list clears all trackers. Nonempty lists
/// must contain nonempty tiers and at most 32 distinct HTTP(S) or UDP URLs. UDP
/// requires a nonzero port. Errors identify the tier and position without echoing URLs.
///
/// # Errors
/// Returns a description of the first invalid tier or URL.
pub fn validate_tracker_tiers(tiers: &[Vec<String>]) -> Result<(), String> {
    if tiers.len() > MAX_EDITED_TRACKERS
        || tiers
            .iter()
            .map(Vec::len)
            .try_fold(0usize, usize::checked_add)
            .is_none_or(|n| n > MAX_EDITED_TRACKERS)
    {
        return Err(format!(
            "At most {MAX_EDITED_TRACKERS} trackers are allowed"
        ));
    }
    let mut seen = HashSet::new();
    for (tier, urls) in tiers.iter().enumerate() {
        if urls.is_empty() {
            return Err(format!("Tier {} has no trackers", tier + 1));
        }
        for (index, raw) in urls.iter().enumerate() {
            let at = || format!("Tier {}, tracker {}", tier + 1, index + 1);
            let url = parse_tracker(raw)
                .ok_or_else(|| format!("{}: not a valid http(s) or udp tracker URL", at()))?;
            if !seen.insert(url) {
                return Err(format!("{}: duplicate tracker URL", at()));
            }
        }
    }
    Ok(())
}

pub(super) fn parse_tracker(raw: &str) -> Option<Url> {
    if raw.len() > MAX_TRACKER_URL_BYTES
        || raw
            .chars()
            .any(|c| c.is_whitespace() || c.is_control() || c == '\\')
        || !raw.split_once("://").is_some_and(|(scheme, rest)| {
            ["http", "https", "udp"]
                .iter()
                .any(|s| scheme.eq_ignore_ascii_case(s))
                && !rest.starts_with('/')
        })
    {
        return None;
    }
    let url = Url::parse(raw).ok()?;
    (matches!(url.scheme(), "http" | "https" | "udp")
        && url.host_str().is_some_and(|host| !host.is_empty())
        && url.port_or_known_default().is_some_and(|port| port != 0)
        && url.fragment().is_none()
        && url.as_str().len() <= MAX_TRACKER_URL_BYTES)
        .then_some(url)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tracker_edits_validate_byte_limits_and_urls_without_echoing_credentials() {
        let base = "https://example.org/announce?passkey=";
        let at_limit = format!("{base}{}", "x".repeat(MAX_TRACKER_URL_BYTES - base.len()));
        assert!(validate_tracker_tiers(&[vec![at_limit.clone()]]).is_ok());
        let error =
            validate_tracker_tiers(&[vec![format!("{at_limit}x")]]).expect_err("overlength URL");
        assert_eq!(
            error,
            "Tier 1, tracker 1: not a valid http(s) or udp tracker URL"
        );
        assert!(validate_tracker_tiers(&[]).is_ok());
        assert!(validate_tracker_tiers(&[vec![]]).is_err());
        assert!(
            validate_tracker_tiers(&[vec![
                "http://example.org/announce".into(),
                "http://example.org:80/announce".into(),
            ]])
            .is_err()
        );
        for url in [
            "ftp://example.org/announce",
            "udp://example.org/announce",
            "udp://example.org:0",
            "https:///example.org/announce",
            "https:tracker.example/announce?next=http://example.org",
            "https://example.org/announce#fragment",
        ] {
            assert!(validate_tracker_tiers(&[vec![url.into()]]).is_err());
        }
        let too_many = (0..=MAX_EDITED_TRACKERS)
            .map(|i| format!("https://example.org/{i}"))
            .collect();
        assert!(validate_tracker_tiers(&[too_many]).is_err());
    }
}
