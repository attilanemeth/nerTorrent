use super::FetchError;

/// Download quota and received-byte accounting shared with the caller's other traffic.
pub trait RangeThrottle: Send {
    /// Whether this fetch needs quota. Checked once per planned range.
    fn limited(&self) -> bool;

    /// Waits for up to `bytes` of credit. A successful grant is nonzero and can be partial.
    fn acquire(&mut self, bytes: u32) -> impl Future<Output = Result<u32, FetchError>> + Send;

    /// Returns unused credit before the next request or when the fetch is dropped.
    fn refund(&mut self, bytes: u32);

    /// Accounts every body chunk, including bytes beyond the current grant. A grant of zero
    /// accompanies unlimited reads. Implementations should refund any unused grant here.
    fn received(&mut self, granted: u32, bytes: usize);
}

impl RangeThrottle for () {
    fn limited(&self) -> bool {
        false
    }

    async fn acquire(&mut self, _bytes: u32) -> Result<u32, FetchError> {
        Err(FetchError::QuotaUnavailable)
    }

    fn refund(&mut self, _bytes: u32) {}

    fn received(&mut self, _granted: u32, _bytes: usize) {}
}
