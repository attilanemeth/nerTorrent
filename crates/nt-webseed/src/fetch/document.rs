use std::fmt;

use bytes::Bytes;
use nt_net::http_client::Response;
use reqwest::header::{self, HeaderValue};
use url::Url;

use super::{FetchError, Fetcher, GetHeaders, GetState, ReadBody, RedirectTarget};
use crate::response::{self, ResponseError};
use crate::url::is_http_url;

mod body;

use body::CappedBody;

const MAX_COOKIE_BYTES: usize = 4 * 1024;
const MAX_DOCUMENT_REDIRECTS: usize = 5;

/// Options for one full-document HTTP GET.
#[non_exhaustive]
pub struct DocumentRequest {
    /// Optional Cookie header value of at most 4 KiB of visible ASCII or spaces.
    /// A redirect to a different origin clears it for the rest of the request.
    pub cookie: Option<HeaderValue>,
    /// Maximum body bytes, capped by the fetcher's body and in-flight limits and by
    /// `u32::MAX` (the largest single byte reservation).
    pub max_body: u64,
}

impl DocumentRequest {
    /// Creates a request with the given body cap and no cookie.
    #[must_use]
    pub const fn new(max_body: u64) -> Self {
        Self {
            cookie: None,
            max_body,
        }
    }
}

impl fmt::Debug for DocumentRequest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DocumentRequest")
            .field("max_body", &self.max_body)
            .finish_non_exhaustive()
    }
}

/// The result of fetching a document or encountering a terminal magnet redirect.
pub enum Document {
    /// The HTTP 200 response bytes as sent by the server, without decompression.
    Body(Bytes),
    /// A validated magnet URI returned in a redirect's Location.
    MagnetRedirect(String),
}

impl fmt::Debug for Document {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Body(bytes) => f.debug_struct("Body").field("len", &bytes.len()).finish(),
            Self::MagnetRedirect(_) => f.write_str("MagnetRedirect(..)"),
        }
    }
}

impl Fetcher {
    /// Fetches a complete HTTP(S) document, ignoring its Content-Type. Returns a validated
    /// magnet redirect to the caller without issuing a request for it.
    ///
    /// The address policy applies to the starting URL and each HTTP(S) hop. Explicit
    /// proxies have the same DNS behavior as in [`Self::with_proxy`]. The deadline
    /// includes byte reservation, redirects and body reads. At most five redirects
    /// are accepted, or fewer if configured.
    pub async fn fetch_document(
        &self,
        url: &Url,
        opts: DocumentRequest,
    ) -> Result<Document, FetchError> {
        if !is_http_url(url) {
            return Err(FetchError::InvalidDocumentUrl);
        }
        let mut headers = GetHeaders {
            cookie: opts.cookie,
            ..GetHeaders::default()
        };
        if let Some(cookie) = &mut headers.cookie {
            if cookie.len() > MAX_COOKIE_BYTES
                || !cookie
                    .as_bytes()
                    .iter()
                    .all(|byte| matches!(byte, b' '..=b'~'))
            {
                return Err(FetchError::InvalidCookie);
            }
            cookie.set_sensitive(true);
        }

        let max_body = opts
            .max_body
            .min(self.config.max_body_bytes)
            .min(self.config.max_in_flight_bytes as u64)
            .min(u64::from(u32::MAX)) as u32;
        let mut url = url.clone();
        url.set_fragment(None);
        let target = RedirectTarget {
            url,
            filter: self.config.address_filter,
        };
        self.while_open(async {
            tokio::time::timeout(self.config.request_timeout, async {
                let _permit = self.reserve_bytes(max_body).await?;
                let (document, _) = self
                    .get(
                        target,
                        headers,
                        &mut GetState::default(),
                        false,
                        &mut DocumentReader { max_body },
                    )
                    .await?;
                Ok(document)
            })
            .await
            .unwrap_or(Err(FetchError::Timeout))
        })
        .await
    }
}

struct DocumentReader {
    max_body: u32,
}

impl ReadBody for DocumentReader {
    type Output = Document;

    fn redirect_limit(&self, configured: usize) -> usize {
        configured.min(MAX_DOCUMENT_REDIRECTS)
    }

    fn redirect_output(&self, location: &[u8]) -> Result<Option<Document>, ResponseError> {
        Ok(response::magnet_redirect(location)?
            .map(|location| Document::MagnetRedirect(location.to_owned())))
    }

    async fn read_body(
        &mut self,
        _fetcher: &Fetcher,
        mut response: Response,
        state: &mut GetState,
    ) -> Result<Document, FetchError> {
        let status = response.status().as_u16();
        if status != 200 {
            return Err(ResponseError::Status(status).into());
        }
        let declared = response.content_length();
        if declared.is_none() && response.headers().contains_key(header::CONTENT_LENGTH) {
            return Err(ResponseError::InvalidContentLength.into());
        }
        let mut body = CappedBody::new(self.max_body as usize, declared)?;
        while let Some(chunk) = state.chunk(&mut response).await? {
            body.push(&chunk)?;
        }
        Ok(Document::Body(body.finish()))
    }
}

#[cfg(test)]
mod tests;
