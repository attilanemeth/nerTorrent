//! Bounded histories sampled by the engine's one-second tick.

use std::collections::VecDeque;

use nt_api::snapshot::{RateHistory, RateSample};

const SHORT_CAPACITY: usize = 300;
const LONG_CAPACITY: usize = 180;
const AVERAGE_SECONDS: u64 = 10;
const BYTES_PER_KIB: u64 = 1024;

/// One pointer until the first nonzero sample. Each allocated history holds 480 rate pairs.
#[derive(Debug, Default)]
pub(crate) struct RateHistoryBuffer(Option<Box<History>>);

#[derive(Debug)]
struct History {
    one_second: VecDeque<StoredRateSample>,
    ten_seconds: VecDeque<StoredRateSample>,
    last_second: u64,
    sum_download: u64,
    sum_upload: u64,
}

#[derive(Debug, Default, Clone, Copy)]
struct StoredRateSample {
    download_kib: u32,
    upload_kib: u32,
}

impl StoredRateSample {
    fn from_bytes(download: u64, upload: u64) -> Self {
        let to_kib = |rate| u32::try_from(rate / BYTES_PER_KIB).unwrap_or(u32::MAX);
        Self {
            download_kib: to_kib(download),
            upload_kib: to_kib(upload),
        }
    }
}

impl From<StoredRateSample> for RateSample {
    fn from(sample: StoredRateSample) -> Self {
        Self {
            download: u64::from(sample.download_kib) * BYTES_PER_KIB,
            upload: u64::from(sample.upload_kib) * BYTES_PER_KIB,
        }
    }
}

impl RateHistoryBuffer {
    pub(crate) fn record(&mut self, second: u64, download: u64, upload: u64) {
        if second == 0 || (self.0.is_none() && download == 0 && upload == 0) {
            return;
        }
        let history = self.0.get_or_insert_with(|| {
            Box::new(History {
                one_second: VecDeque::with_capacity(SHORT_CAPACITY),
                ten_seconds: VecDeque::with_capacity(LONG_CAPACITY),
                last_second: second - 1,
                sum_download: 0,
                sum_upload: 0,
            })
        });
        if second <= history.last_second {
            return;
        }

        let missing = second - history.last_second - 1;
        if missing > 0 {
            append_zeros(&mut history.one_second, SHORT_CAPACITY, missing);
            let completed = (second - 1) / AVERAGE_SECONDS - history.last_second / AVERAGE_SECONDS;
            if completed > 0 {
                history.complete_average();
                append_zeros(&mut history.ten_seconds, LONG_CAPACITY, completed - 1);
            }
        }

        push(
            &mut history.one_second,
            SHORT_CAPACITY,
            StoredRateSample::from_bytes(download, upload),
        );
        history.sum_download = history.sum_download.saturating_add(download);
        history.sum_upload = history.sum_upload.saturating_add(upload);
        history.last_second = second;
        if second.is_multiple_of(AVERAGE_SECONDS) {
            history.complete_average();
        }
    }

    pub(crate) fn snapshot(&self) -> RateHistory {
        self.0
            .as_ref()
            .map_or_else(RateHistory::default, |history| RateHistory {
                sampled_through: history.last_second,
                one_second: history
                    .one_second
                    .iter()
                    .copied()
                    .map(RateSample::from)
                    .collect(),
                ten_seconds: history
                    .ten_seconds
                    .iter()
                    .copied()
                    .map(RateSample::from)
                    .collect(),
            })
    }
}

impl History {
    fn complete_average(&mut self) {
        push(
            &mut self.ten_seconds,
            LONG_CAPACITY,
            StoredRateSample::from_bytes(
                std::mem::take(&mut self.sum_download) / AVERAGE_SECONDS,
                std::mem::take(&mut self.sum_upload) / AVERAGE_SECONDS,
            ),
        );
    }
}

fn push(ring: &mut VecDeque<StoredRateSample>, capacity: usize, sample: StoredRateSample) {
    if ring.len() == capacity {
        ring.pop_front();
    }
    ring.push_back(sample);
}

fn append_zeros(ring: &mut VecDeque<StoredRateSample>, capacity: usize, count: u64) {
    let count = count.min(capacity as u64) as usize;
    ring.drain(..(ring.len() + count).saturating_sub(capacity));
    ring.resize(ring.len() + count, StoredRateSample::default());
}

#[cfg(test)]
mod tests {
    #[test]
    fn rate_history_preserves_multigib_samples_and_averages() {
        use super::*;

        let mut history = RateHistoryBuffer::default();
        let download = 5 * 1024_u64.pow(3);
        let upload = 6 * 1024_u64.pow(3);
        for second in 1..=10 {
            history.record(second, download, upload);
        }
        let sample = history.snapshot();
        for rate in [&sample.one_second[9], &sample.ten_seconds[0]] {
            assert_eq!(rate.download, download);
            assert_eq!(rate.upload, upload);
        }
    }

    #[test]
    fn rate_history_compacts_after_averaging() {
        use super::*;

        let mut history = RateHistoryBuffer::default();
        for second in 1..10 {
            history.record(second, 2_047, 1);
        }
        history.record(10, 2_057, 1);
        history.record(11, u64::MAX, 0);

        let sample = history.snapshot();
        assert_eq!(sample.one_second[0].download, 1_024);
        assert_eq!(sample.one_second[0].upload, 0);
        assert_eq!(sample.ten_seconds[0].download, 2_048);
        assert_eq!(
            sample.one_second[10].download,
            u64::from(u32::MAX) * BYTES_PER_KIB,
        );
    }

    #[test]
    fn lazy_history_wraps_at_both_resolutions_and_averages() {
        use super::*;

        let mut history = RateHistoryBuffer::default();
        for second in 1..=12 {
            history.record(second, 0, 0);
        }
        assert!(history.0.is_none());
        assert_eq!(history.snapshot(), RateHistory::default());
        history.record(13, 30 * BYTES_PER_KIB, 70 * BYTES_PER_KIB);
        assert!(history.0.is_some());
        for second in 14..=20 {
            history.record(second, 0, 0);
        }
        let sample = history.snapshot();
        assert_eq!(sample.one_second.len(), 8);
        assert_eq!(
            sample.ten_seconds,
            [RateSample {
                download: 3 * BYTES_PER_KIB,
                upload: 7 * BYTES_PER_KIB,
            }]
        );

        for second in 21..=2_001 {
            history.record(second, second * BYTES_PER_KIB, second * 3 * BYTES_PER_KIB);
        }
        let sample = history.snapshot();
        assert_eq!(sample.sampled_through, 2_001);
        assert_eq!(sample.one_second.len(), 300);
        assert_eq!(sample.one_second[0].download, 1_702 * BYTES_PER_KIB);
        assert_eq!(sample.one_second[299].upload, 6_003 * BYTES_PER_KIB);
        assert_eq!(sample.ten_seconds.len(), 180);
        assert_eq!(
            sample.ten_seconds[0],
            RateSample {
                download: 205 * BYTES_PER_KIB,
                upload: 616 * BYTES_PER_KIB,
            }
        );
        assert_eq!(
            sample.ten_seconds[179],
            RateSample {
                download: 1_995 * BYTES_PER_KIB,
                upload: 5_986 * BYTES_PER_KIB,
            }
        );
    }

    #[test]
    fn missed_ticks_fill_only_the_retained_windows() {
        use super::*;

        let mut history = RateHistoryBuffer::default();
        history.record(9, 20 * BYTES_PER_KIB, 0);
        history.record(21, 2 * BYTES_PER_KIB, 0);
        let sample = history.snapshot();
        assert_eq!(sample.one_second.len(), 13);
        assert_eq!(
            sample
                .ten_seconds
                .iter()
                .map(|s| s.download)
                .collect::<Vec<_>>(),
            [2 * BYTES_PER_KIB, 0]
        );

        history.record(86_400, 5 * BYTES_PER_KIB, 0);
        let sample = history.snapshot();
        assert_eq!(sample.one_second.len(), 300);
        assert_eq!(sample.one_second[299].download, 5 * BYTES_PER_KIB);
        assert_eq!(sample.ten_seconds, vec![RateSample::default(); 180]);
    }
}
