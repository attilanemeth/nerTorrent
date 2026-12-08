//! JSON decoding for update manifests. The updater plugin validates the release schema.

pub(super) const LIMIT: usize = 256 * 1024;

pub(super) fn parse(bytes: &[u8]) -> serde_json::Result<serde_json::Value> {
    serde_json::from_slice(bytes)
}
