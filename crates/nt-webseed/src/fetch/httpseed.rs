use std::sync::{Arc, MutexGuard, PoisonError};

use bytes::Bytes;
use nt_net::http_client::Response;
use reqwest::header;

use super::{
    FetchError, Fetcher, GetHeaders, GetState, ReadBody, RedirectCache, RedirectTarget,
    single_header,
};
use crate::httpseed::{MAX_RETRY_BODY_BYTES, Outcome, Request, parse_retry_body};
use crate::response::{BodyValidator, ResponseError, validate_content_encoding};

const MAX_CACHED_HTTPSEEDS: usize = 32;

pub(super) type HttpseedRedirectCache = RedirectCache<Arc<HttpseedRedirect>, MAX_CACHED_HTTPSEEDS>;

pub(super) struct HttpseedRedirect {
    target: RedirectTarget,
    query: RedirectQuery,
}

enum RedirectQuery {
    Forwarded { prefix_len: usize },
    Opaque { original_params: String },
}

impl HttpseedRedirect {
    pub(super) fn new(request: &Request, target: RedirectTarget) -> Self {
        let params = request.piece_params();
        let query = match target
            .url
            .query()
            .and_then(|query| query.strip_suffix(params))
        {
            Some(prefix) if prefix.is_empty() || prefix.ends_with('&') => {
                RedirectQuery::Forwarded {
                    prefix_len: prefix.len(),
                }
            }
            // An endpoint may redirect to a URL for a specific piece or range.
            _ => RedirectQuery::Opaque {
                original_params: params.to_owned(),
            },
        };
        Self { target, query }
    }

    fn target_for(&self, request: &Request) -> Option<RedirectTarget> {
        let params = request.piece_params();
        let mut target = self.target.clone();
        match &self.query {
            RedirectQuery::Forwarded { prefix_len } => {
                let mut query = target.url.query()?.get(..*prefix_len)?.to_owned();
                query.push_str(params);
                target.url.set_query(Some(&query));
            }
            RedirectQuery::Opaque { original_params } if original_params == params => {}
            RedirectQuery::Opaque { .. } => return None,
        }
        Some(target)
    }
}

impl Fetcher {
    /// Fetches one BEP 17 piece request using the shared HTTP transport and byte budget.
    /// A successful data response contains the entire validated body in one chunk.
    /// The caller owns retry scheduling, integrity verification and downstream buffering.
    /// A 503 body counts against the body and in-flight byte limits, up to 20 bytes. Its delay
    /// is also clamped to `min_retry_after..=max_retry_after`.
    ///
    /// Successful permanent redirects are cached by seed URL. A target whose query ends with the
    /// forwarded piece parameters can be reused for new requests. Other targets are reused for
    /// identical parameters. A stale target is evicted and the original URL is tried once
    /// if no body bytes were received.
    pub async fn fetch_httpseed(
        &self,
        request: &Request,
    ) -> Result<Outcome<Vec<Bytes>>, FetchError> {
        self.while_open(self.fetch_httpseed_inner(request)).await
    }

    async fn fetch_httpseed_inner(
        &self,
        request: &Request,
    ) -> Result<Outcome<Vec<Bytes>>, FetchError> {
        let expected = request.expected_len();
        self.check_request_size(expected)?;
        let retry_limit = u64::from(MAX_RETRY_BODY_BYTES)
            .min(self.config.max_body_bytes)
            .min(self.config.max_in_flight_bytes as u64);
        let _permit = self.reserve_bytes(expected.max(retry_limit as u32)).await?;
        tokio::time::timeout(
            self.config.request_timeout,
            self.receive_httpseed_with_cache(request, retry_limit),
        )
        .await
        .unwrap_or(Err(FetchError::Timeout))
    }

    fn lock_httpseed_redirects(&self) -> MutexGuard<'_, HttpseedRedirectCache> {
        self.httpseed_redirects
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    async fn receive_httpseed_with_cache(
        &self,
        request: &Request,
        retry_limit: u64,
    ) -> Result<Outcome<Vec<Bytes>>, FetchError> {
        let seed = request.seed_url();
        let cached = self.lock_httpseed_redirects().get_mut(seed).cloned();
        let mut state = GetState::default();
        if let Some(entry) = cached
            && let Some(target) = entry.target_for(request)
        {
            match self
                .receive_httpseed(target, request, retry_limit, &mut state, true)
                .await
            {
                Ok((outcome, redirect)) => {
                    // Another request may have replaced or evicted the entry while we waited.
                    if let Some(target) = redirect
                        && let Some(current) = self.lock_httpseed_redirects().get_mut(seed)
                        && Arc::ptr_eq(current, &entry)
                    {
                        *current = Arc::new(HttpseedRedirect::new(request, target));
                    }
                    return Ok(outcome);
                }
                Err(error) if !error.invalidates_redirect() => return Err(error),
                Err(error) => {
                    self.lock_httpseed_redirects()
                        .remove_if(seed, |current| Arc::ptr_eq(current, &entry));
                    state.recover_cached(error)?;
                }
            }
        }

        let start = RedirectTarget {
            url: request.url().clone(),
            filter: self.config.address_filter,
        };
        let (outcome, redirect) = self
            .receive_httpseed(start, request, retry_limit, &mut state, false)
            .await?;
        if let Some(target) = redirect {
            let entry = Arc::new(HttpseedRedirect::new(request, target));
            self.lock_httpseed_redirects().insert(seed.clone(), entry);
        }
        Ok(outcome)
    }

    async fn receive_httpseed(
        &self,
        target: RedirectTarget,
        request: &Request,
        retry_limit: u64,
        state: &mut GetState,
        cached: bool,
    ) -> Result<(Outcome<Vec<Bytes>>, Option<RedirectTarget>), FetchError> {
        let mut body = HttpseedBody {
            expected_len: request.expected_len(),
            retry_limit,
        };
        let (outcome, redirect) = self
            .get(target, GetHeaders::default(), state, cached, &mut body)
            .await?;
        let redirect = redirect.filter(|_| matches!(outcome, Outcome::Data(_)));
        Ok((outcome, redirect))
    }
}

struct HttpseedBody {
    expected_len: u32,
    retry_limit: u64,
}

impl ReadBody for HttpseedBody {
    type Output = Outcome<Vec<Bytes>>;

    async fn read_body(
        &mut self,
        fetcher: &Fetcher,
        mut response: Response,
        state: &mut GetState,
    ) -> Result<Outcome<Vec<Bytes>>, FetchError> {
        let status = response.status().as_u16();
        if !matches!(status, 200 | 503) {
            return Err(ResponseError::Status(status).into());
        }
        validate_content_encoding(single_header(response.headers(), header::CONTENT_ENCODING)?)?;
        let declared = response.content_length();
        if status == 503 {
            let retry_limit = self.retry_limit;
            if declared.is_some_and(|len| len > retry_limit) {
                return Err(ResponseError::BodyTooLarge.into());
            }
            let mut body = Vec::with_capacity(retry_limit as usize);
            while let Some(chunk) = state.chunk(&mut response).await? {
                if chunk.len() as u64 > retry_limit - body.len() as u64 {
                    return Err(ResponseError::BodyTooLarge.into());
                }
                body.extend_from_slice(&chunk);
            }
            let delay = parse_retry_body(&body, retry_limit)?;
            let delay = delay
                .max(fetcher.config.min_retry_after)
                .min(fetcher.config.max_retry_after);
            return Ok(Outcome::RetryAfter(delay));
        }

        let validator = BodyValidator::new(
            u64::from(self.expected_len),
            declared,
            fetcher.config.max_body_bytes,
        )?;
        let body = state
            .read_validated_body(response, self.expected_len, validator)
            .await?;
        Ok(Outcome::Data(vec![body]))
    }
}
