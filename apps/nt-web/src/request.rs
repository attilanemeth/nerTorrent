use std::time::Duration;

use http_body_util::{BodyExt, LengthLimitError, Limited};
use hyper::body::{Body, Buf};
use hyper::header::{CONTENT_LENGTH, HOST, HeaderName, ORIGIN};
use hyper::http::uri::Authority;
use hyper::{HeaderMap, Method, StatusCode};
use serde::de::DeserializeOwned;

pub(crate) const MAX_JSON_BYTES: usize = 1024 * 1024;
// Commands and torrent uploads can be substantially larger than login credentials.
pub(crate) const BODY_READ_TIMEOUT: Duration = Duration::from_secs(60);
const REQUEST_HEADER: HeaderName = HeaderName::from_static("x-nt-request");

pub(crate) fn unique_header(headers: &HeaderMap, name: HeaderName) -> Result<Option<&str>, ()> {
    let mut entries = headers.get_all(name).into_iter();
    let value = entries.next().map(|value| value.to_str()).transpose();
    if entries.next().is_some() {
        return Err(());
    }
    value.map_err(|_| ())
}

/// Whether an API request satisfies the custom-header and same-Host origin checks.
/// Both HTTP and HTTPS origins are accepted, including with a TLS-terminating proxy.
#[must_use]
pub fn csrf_allowed(method: &Method, headers: &HeaderMap) -> bool {
    if *method != Method::GET && unique_header(headers, REQUEST_HEADER) != Ok(Some("1")) {
        return false;
    }
    match unique_header(headers, ORIGIN) {
        Ok(None) => true,
        Ok(Some(origin)) => {
            let Some((scheme, authority)) = origin.split_once("://") else {
                return false;
            };
            (scheme.eq_ignore_ascii_case("http") || scheme.eq_ignore_ascii_case("https"))
                && !authority.contains(['@', '/', '?', '#'])
                && authority.parse::<Authority>().is_ok()
                && unique_header(headers, HOST)
                    .is_ok_and(|host| host.is_some_and(|host| authority.eq_ignore_ascii_case(host)))
        }
        Err(()) => false,
    }
}

pub(crate) type ReadError = (StatusCode, &'static str);

/// Reads into a single buffer, releasing each source frame before reading the next.
///
/// # Errors
/// Returns a [`LengthLimitError`] if the limit is exceeded, or the underlying body error.
pub async fn collect_body<B>(
    body: B,
    limit: usize,
) -> Result<Vec<u8>, Box<dyn std::error::Error + Send + Sync>>
where
    B: Body,
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    let mut body = std::pin::pin!(Limited::new(body, limit));
    let mut bytes = Vec::new();
    while let Some(frame) = body.frame().await {
        if let Ok(mut data) = frame?.into_data() {
            let required = bytes.len() + data.remaining();
            if required > bytes.capacity() {
                let capacity = bytes.capacity().saturating_mul(2).min(limit).max(required);
                bytes.reserve_exact(capacity - bytes.len());
            }
            while data.has_remaining() {
                let chunk = data.chunk();
                bytes.extend_from_slice(chunk);
                data.advance(chunk.len());
            }
        }
    }
    Ok(bytes)
}

pub(crate) async fn read_body<B>(
    headers: &HeaderMap,
    body: B,
    limit: usize,
    limit_message: &'static str,
    timeout: Duration,
) -> Result<Vec<u8>, ReadError>
where
    B: Body,
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    const BAD_LENGTH: (StatusCode, &str) = (StatusCode::BAD_REQUEST, "Invalid Content-Length.");
    let too_large = (StatusCode::PAYLOAD_TOO_LARGE, limit_message);
    if let Some(len) = unique_header(headers, CONTENT_LENGTH).map_err(|()| BAD_LENGTH)? {
        let len = len.trim();
        if len.is_empty() || !len.bytes().all(|b| b.is_ascii_digit()) {
            return Err(BAD_LENGTH);
        }
        if len.parse::<usize>().map_err(|_| too_large)? > limit {
            return Err(too_large);
        }
    }
    if body.size_hint().lower() > limit as u64 {
        return Err(too_large);
    }
    match tokio::time::timeout(timeout, collect_body(body, limit)).await {
        Ok(Ok(bytes)) => Ok(bytes),
        Ok(Err(err)) if err.is::<LengthLimitError>() => Err(too_large),
        Ok(Err(_)) => Err((StatusCode::BAD_REQUEST, "Could not read request body.")),
        Err(_) => Err((StatusCode::REQUEST_TIMEOUT, "Request body timed out.")),
    }
}

pub(crate) async fn read_json_object<T, B>(
    headers: &HeaderMap,
    body: B,
    limit: usize,
    limit_message: &'static str,
    timeout: Duration,
) -> Result<T, ReadError>
where
    T: DeserializeOwned,
    B: Body,
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    let bytes = read_body(headers, body, limit, limit_message, timeout).await?;
    const BAD_JSON: (StatusCode, &str) = (StatusCode::BAD_REQUEST, "Invalid JSON body.");
    // A derived struct can also deserialize from a JSON array, but this API expects an object.
    if bytes.iter().find(|b| !b.is_ascii_whitespace()) != Some(&b'{') {
        return Err(BAD_JSON);
    }
    serde_json::from_slice(&bytes).map_err(|_| BAD_JSON)
}
