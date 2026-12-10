//! Pure validation of HTTP responses and redirect targets.

use nt_metainfo::Magnet;
use thiserror::Error;
use url::Url;

use crate::planner::FileRange;
use crate::url::is_http_url;

mod retry_after;

pub use retry_after::parse_retry_after;

/// A satisfied Content-Range with a known resource length.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ContentRange {
    /// Inclusive start of the range.
    pub start: u64,
    /// Inclusive end of the range.
    pub end: u64,
    /// Total length of the file in bytes.
    pub total: u64,
}

/// An invalid or unsuccessful HTTP response.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum ResponseError {
    #[error("web seed returned HTTP {0}")]
    Status(u16),
    #[error("missing or invalid Content-Range")]
    InvalidContentRange,
    #[error("Content-Length conflicts with response framing")]
    InvalidContentLength,
    #[error("Content-Range does not match the requested file range")]
    RangeMismatch,
    #[error("web seed responded with a full file to a partial range")]
    UnexpectedFullResponse,
    #[error("response has an unsupported Content-Encoding")]
    ContentEncoding,
    #[error("response has multiple {0} headers")]
    MultipleHeaders(&'static str),
    #[error("response exceeds the configured byte limit")]
    BodyTooLarge,
    #[error("expected {expected} response bytes, got {actual}")]
    WrongLength { expected: u64, actual: u64 },
    #[error("HTTP seed returned an invalid retry delay in its HTTP 503 body")]
    InvalidRetryDelay,
    #[error("missing or invalid redirect Location")]
    InvalidLocation,
    #[error("web seed exceeded the redirect limit")]
    TooManyRedirects,
}

impl ResponseError {
    /// Whether this response calls for retry backoff. A permanent response can apply
    /// to just one file (for example, 404).
    #[must_use]
    pub const fn is_retryable(self) -> bool {
        matches!(self, Self::Status(500..=599) | Self::InvalidRetryDelay)
    }
}

/// Parses a complete `bytes start-end/total` header value. Wildcard totals and
/// unsatisfied ranges cannot validate a successful request.
pub fn parse_content_range(raw: &[u8]) -> Result<ContentRange, ResponseError> {
    let value = std::str::from_utf8(raw)
        .map_err(|_| ResponseError::InvalidContentRange)?
        .trim_matches([' ', '\t']);
    let (_, rest) = value
        .split_once(' ')
        .filter(|(unit, _)| unit.eq_ignore_ascii_case("bytes"))
        .ok_or(ResponseError::InvalidContentRange)?;
    let (start, rest) = rest
        .split_once('-')
        .ok_or(ResponseError::InvalidContentRange)?;
    let (end, total) = rest
        .split_once('/')
        .ok_or(ResponseError::InvalidContentRange)?;
    let range = ContentRange {
        start: parse_decimal(start)?,
        end: parse_decimal(end)?,
        total: parse_decimal(total)?,
    };
    if range.start > range.end || range.end >= range.total {
        return Err(ResponseError::InvalidContentRange);
    }
    Ok(range)
}

pub(crate) fn parse_decimal(value: &str) -> Result<u64, ResponseError> {
    if value.is_empty() || !value.bytes().all(|b| b.is_ascii_digit()) {
        return Err(ResponseError::InvalidContentRange);
    }
    value
        .parse()
        .map_err(|_| ResponseError::InvalidContentRange)
}

/// Headers relevant to validating a single-range response.
#[derive(Debug, Clone, Copy)]
pub struct ResponseHead<'a> {
    /// HTTP status code.
    pub status: u16,
    /// Raw Content-Range value, when present.
    pub content_range: Option<&'a [u8]>,
    /// Exact body length from HTTP framing, when known before reading the body.
    pub content_length: Option<u64>,
    /// Raw Content-Encoding value, when present.
    pub content_encoding: Option<&'a [u8]>,
}

/// Validates the response headers and starts streaming body length validation.
pub fn validate_head(
    requested: FileRange,
    head: ResponseHead<'_>,
    max_body_bytes: u64,
) -> Result<BodyValidator, ResponseError> {
    match head.status {
        206 => {
            let actual = parse_content_range(
                head.content_range
                    .ok_or(ResponseError::InvalidContentRange)?,
            )?;
            if actual.start != requested.start()
                || actual.end != requested.end()
                || actual.total != requested.file_len()
            {
                return Err(ResponseError::RangeMismatch);
            }
        }
        200 if !requested.is_whole_file() => return Err(ResponseError::UnexpectedFullResponse),
        200 if head.content_range.is_some() => return Err(ResponseError::InvalidContentRange),
        200 => {}
        status => return Err(ResponseError::Status(status)),
    }
    validate_content_encoding(head.content_encoding)?;
    BodyValidator::new(
        u64::from(requested.byte_len()),
        head.content_length,
        max_body_bytes,
    )
}

pub(crate) fn validate_content_encoding(encoding: Option<&[u8]>) -> Result<(), ResponseError> {
    if let Some(encoding) = encoding
        && !std::str::from_utf8(encoding).is_ok_and(|value| {
            value
                .trim_matches([' ', '\t'])
                .eq_ignore_ascii_case("identity")
        })
    {
        return Err(ResponseError::ContentEncoding);
    }
    Ok(())
}

/// Counts streaming bytes before the caller retains them. No body data is stored.
#[derive(Debug)]
pub struct BodyValidator {
    expected: u64,
    max: u64,
    received: u64,
}

impl BodyValidator {
    pub(crate) fn new(
        expected: u64,
        content_length: Option<u64>,
        max: u64,
    ) -> Result<Self, ResponseError> {
        if expected > max {
            return Err(ResponseError::BodyTooLarge);
        }
        let body = Self {
            expected,
            max,
            received: 0,
        };
        if let Some(declared) = content_length {
            body.check_upper_bound(declared)?;
            if declared != expected {
                return Err(ResponseError::WrongLength {
                    expected,
                    actual: declared,
                });
            }
        }
        Ok(body)
    }

    /// Accounts for a chunk, rejecting the response as soon as it exceeds a limit.
    pub fn push(&mut self, chunk_len: u64) -> Result<(), ResponseError> {
        let received = self
            .received
            .checked_add(chunk_len)
            .ok_or(ResponseError::BodyTooLarge)?;
        self.check_upper_bound(received)?;
        self.received = received;
        Ok(())
    }

    /// Checks the exact length at end-of-body.
    pub fn finish(self) -> Result<(), ResponseError> {
        if self.received != self.expected {
            return Err(ResponseError::WrongLength {
                expected: self.expected,
                actual: self.received,
            });
        }
        Ok(())
    }

    fn check_upper_bound(&self, length: u64) -> Result<(), ResponseError> {
        if length > self.max {
            return Err(ResponseError::BodyTooLarge);
        }
        if length > self.expected {
            return Err(ResponseError::WrongLength {
                expected: self.expected,
                actual: length,
            });
        }
        Ok(())
    }
}

/// Whether a GET can follow this HTTP status.
#[must_use]
pub const fn is_redirect(status: u16) -> bool {
    matches!(status, 301 | 302 | 303 | 307 | 308)
}

/// Resolves a Location against the current request URL. `followed` is the number
/// already followed. The first redirect is refused when `limit` is zero.
pub fn resolve_redirect(
    current: &Url,
    location: &[u8],
    followed: usize,
    limit: usize,
) -> Result<Url, ResponseError> {
    if followed >= limit {
        return Err(ResponseError::TooManyRedirects);
    }
    let mut next = current
        .join(redirect_location(location)?)
        .map_err(|_| ResponseError::InvalidLocation)?;
    if !is_http_url(&next) {
        return Err(ResponseError::InvalidLocation);
    }
    next.set_fragment(None);
    Ok(next)
}

/// Classifies a document redirect as a validated BitTorrent magnet or an ordinary Location.
/// The returned magnet excludes surrounding HTTP whitespace.
pub fn magnet_redirect(location: &[u8]) -> Result<Option<&str>, ResponseError> {
    let location = redirect_location(location)?;
    if location
        .split_once(':')
        .is_some_and(|(scheme, _)| scheme.eq_ignore_ascii_case("magnet"))
    {
        Magnet::parse(location).map_err(|_| ResponseError::InvalidLocation)?;
        return Ok(Some(location));
    }
    Ok(None)
}

fn redirect_location(location: &[u8]) -> Result<&str, ResponseError> {
    let location = std::str::from_utf8(location)
        .map_err(|_| ResponseError::InvalidLocation)?
        .trim_matches([' ', '\t']);
    if location.is_empty()
        || location
            .bytes()
            .any(|b| b.is_ascii_whitespace() || b.is_ascii_control() || b == b'\\')
    {
        return Err(ResponseError::InvalidLocation);
    }
    Ok(location)
}

#[cfg(test)]
mod tests;
