//! Sans-IO requests and responses for [BEP 17](https://www.bittorrent.org/beps/bep_0017.html).

use std::fmt;
use std::ops::RangeInclusive;
use std::time::Duration;

use nt_core::PieceIndex;
use nt_metainfo::Metainfo;
use thiserror::Error;
use url::Url;

use crate::response::{BodyValidator, ResponseError, parse_decimal};
use crate::url::{SeedUrl, append_percent_encoded};

// The longest unsigned decimal u64 needs 20 ASCII digits.
pub(crate) const MAX_RETRY_BODY_BYTES: u32 = 20;

/// A piece request cannot be represented as a BEP 17 GET.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum RequestError {
    #[error("BEP 17 requires a v1 info hash")]
    V2Only,
    #[error("piece {0:?} is outside the torrent")]
    InvalidPiece(PieceIndex),
    #[error("invalid HTTP seed byte range {start}-{end} for a {piece_len}-byte piece")]
    InvalidRange {
        start: u32,
        end: u32,
        piece_len: u32,
    },
    #[error("HTTP seed ranges request more than u32::MAX bytes")]
    LengthOverflow,
}

/// A validated piece request. The response data follows range order.
#[derive(Clone)]
pub struct Request {
    url: Url,
    expected_len: u32,
    #[cfg(feature = "fetch")]
    seed: SeedUrl,
    #[cfg(feature = "fetch")]
    params_start: usize,
}

impl fmt::Debug for Request {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Request")
            .field("expected_len", &self.expected_len)
            .finish_non_exhaustive()
    }
}

impl Request {
    /// Builds a GET for an endpoint from `Metainfo::http_seeds`, parsed with [`SeedUrl::parse`].
    /// Ranges are inclusive piece-relative offsets and are sent in the supplied order.
    /// An empty slice requests the entire piece, including a short final piece.
    /// Hybrid torrents use the SHA-1 info hash. V2-only torrents are unsupported.
    pub fn new(
        seed: &SeedUrl,
        metainfo: &Metainfo,
        piece: PieceIndex,
        ranges: &[RangeInclusive<u32>],
    ) -> Result<Self, RequestError> {
        let hash = metainfo.info_hash.v1().ok_or(RequestError::V2Only)?;
        let piece_len = metainfo.piece_len(piece);
        if piece_len == 0 {
            return Err(RequestError::InvalidPiece(piece));
        }

        let mut url = seed.as_url().clone();
        let mut query = url.query().unwrap_or_default().to_owned();
        if !query.is_empty() && !query.ends_with('&') {
            query.push('&');
        }
        #[cfg(feature = "fetch")]
        let params_start = query.len();
        query.push_str("info_hash=");
        append_percent_encoded(&mut query, hash.as_bytes());
        query.push_str("&piece=");
        query.push_str(&piece.0.to_string());

        let mut expected_len = piece_len;
        if !ranges.is_empty() {
            query.push_str("&ranges=");
            expected_len = 0;
            for (index, range) in ranges.iter().enumerate() {
                let (start, end) = (*range.start(), *range.end());
                if range.is_empty() || end >= piece_len {
                    return Err(RequestError::InvalidRange {
                        start,
                        end,
                        piece_len,
                    });
                }
                expected_len = expected_len
                    .checked_add(end - start + 1)
                    .ok_or(RequestError::LengthOverflow)?;
                if index != 0 {
                    query.push(',');
                }
                query.push_str(&start.to_string());
                query.push('-');
                query.push_str(&end.to_string());
            }
        }
        url.set_query(Some(&query));
        Ok(Self {
            url,
            expected_len,
            #[cfg(feature = "fetch")]
            seed: seed.clone(),
            #[cfg(feature = "fetch")]
            params_start,
        })
    }

    /// Request URL, including the BEP 17 query parameters.
    #[must_use]
    pub const fn url(&self) -> &Url {
        &self.url
    }

    /// Exact data length of an HTTP 200 response.
    #[must_use]
    pub const fn expected_len(&self) -> u32 {
        self.expected_len
    }

    #[cfg(feature = "fetch")]
    pub(crate) fn seed_url(&self) -> &Url {
        self.seed.as_url()
    }

    #[cfg(feature = "fetch")]
    pub(crate) fn piece_params(&self) -> &str {
        &self.url.query().unwrap_or_default()[self.params_start..]
    }
}

/// A validated HTTP seed response.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Outcome<T> {
    /// Exact-length payload in request order. The caller verifies piece integrity.
    Data(T),
    /// HTTP 503 with a delay measured from the response.
    RetryAfter(Duration),
}

/// Validates a complete HTTP response body. `expected_len` comes from [`Request::expected_len`].
/// A 503 body must contain only ASCII decimal digits, fit in a `u64`, and be at most
/// 20 bytes long. Valid delays are clamped to 1–3600 seconds, as for `Retry-After`.
pub fn validate_response(
    status: u16,
    expected_len: u32,
    body: &[u8],
    max_body_bytes: u64,
) -> Result<Outcome<&[u8]>, ResponseError> {
    match status {
        200 => {
            let mut validator = BodyValidator::new(u64::from(expected_len), None, max_body_bytes)?;
            validator.push(body.len() as u64)?;
            validator.finish()?;
            Ok(Outcome::Data(body))
        }
        503 => parse_retry_body(body, max_body_bytes).map(Outcome::RetryAfter),
        status => Err(ResponseError::Status(status)),
    }
}

pub(crate) fn parse_retry_body(
    body: &[u8],
    max_body_bytes: u64,
) -> Result<Duration, ResponseError> {
    if body.len() as u64 > max_body_bytes.min(u64::from(MAX_RETRY_BODY_BYTES)) {
        return Err(ResponseError::BodyTooLarge);
    }
    let value = std::str::from_utf8(body).map_err(|_| ResponseError::InvalidRetryDelay)?;
    let seconds = parse_decimal(value).map_err(|_| ResponseError::InvalidRetryDelay)?;
    Ok(Duration::from_secs(seconds.clamp(1, 3600)))
}

#[cfg(test)]
mod tests;
