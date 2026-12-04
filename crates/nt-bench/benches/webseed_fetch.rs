//! Measures the unlimited fetch path and the limited path with a delayed response.
//! Run with `cargo bench -p nt-bench --bench webseed_fetch`.

#![forbid(unsafe_code)]
#![allow(clippy::unwrap_used)]

use std::cell::OnceCell;
use std::collections::HashMap;
use std::hint::black_box;
use std::num::NonZeroU32;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use criterion::{Criterion, Throughput, criterion_group, criterion_main};
use nt_bencode::OwnedValue;
use nt_core::PieceIndex;
use nt_metainfo::Metainfo;
use nt_net::bandwidth::BLOCK_GRANT;
use nt_webseed::fetch::{AddressFilter, FetchConfig, FetchError, Fetcher, RangeThrottle, Seed};
use nt_webseed::planner::Planner;
use nt_webseed::url::{SeedUrl, TorrentPaths};

#[allow(dead_code)]
#[path = "../../nt-session/tests/webseed/http.rs"]
mod http;

struct Unlimited<'a> {
    limit: &'a AtomicU64,
    downloaded: &'a AtomicU64,
    webseed_downloaded: &'a AtomicU64,
}

impl RangeThrottle for Unlimited<'_> {
    fn limited(&self) -> bool {
        self.limit.load(Ordering::Relaxed) != 0
    }

    async fn acquire(&mut self, _bytes: u32) -> Result<u32, FetchError> {
        unreachable!("the benchmark does not enable a limit");
    }

    fn refund(&mut self, _bytes: u32) {
        unreachable!("the benchmark does not enable a limit");
    }

    fn received(&mut self, _granted: u32, bytes: usize) {
        self.downloaded.fetch_add(bytes as u64, Ordering::Relaxed);
        self.webseed_downloaded
            .fetch_add(bytes as u64, Ordering::Relaxed);
    }
}

// Isolate HTTP round-trip costs by making every requested grant immediately available.
struct PlentifulQuota;

impl RangeThrottle for PlentifulQuota {
    fn limited(&self) -> bool {
        true
    }

    async fn acquire(&mut self, bytes: u32) -> Result<u32, FetchError> {
        Ok(bytes)
    }

    fn refund(&mut self, _bytes: u32) {}

    fn received(&mut self, _granted: u32, _bytes: usize) {}
}

fn webseed_fetch(c: &mut Criterion) {
    const SIZE: u32 = 256 * 1024;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let meta = Metainfo::from_info_bytes(
        &OwnedValue::dict()
            .with("name", "fixture")
            .with("length", i64::from(SIZE))
            .with("piece length", i64::from(SIZE))
            .with("pieces", vec![0; 20])
            .to_bytes(),
    )
    .unwrap();
    let files = HashMap::from([("/fixture".into(), vec![b'x'; SIZE as usize])]);
    let make_seed = |delay: Duration| {
        let files = files.clone();
        let server = runtime.block_on(http::Server::start(Arc::new(move |_, req| {
            let reply = http::honest(&files, req, false);
            if delay.is_zero() {
                reply
            } else {
                http::Reply::Delay(delay, Box::new(reply))
            }
        })));
        Seed::new(SeedUrl::parse(&server.url("/fixture")).unwrap())
    };
    let immediate_seed = OnceCell::new();
    let delayed_seed = OnceCell::new();
    let paths = TorrentPaths::from_metainfo(&meta).unwrap();
    let plan = Planner::new(&meta, NonZeroU32::new(SIZE).unwrap())
        .plan_piece(PieceIndex(0))
        .unwrap();
    let subranges = Planner::new(&meta, NonZeroU32::new(BLOCK_GRANT).unwrap())
        .plan_piece(PieceIndex(0))
        .unwrap();
    let [range] = plan.requests.as_slice() else {
        panic!("one range expected");
    };
    let fetcher = Fetcher::new(FetchConfig {
        address_filter: AddressFilter::AllowLocal,
        ..FetchConfig::default()
    })
    .unwrap();
    let limit = AtomicU64::new(0);
    let downloaded = AtomicU64::new(0);
    let webseed_downloaded = AtomicU64::new(0);

    let mut group = c.benchmark_group("webseed_fetch/256_KiB");
    group.throughput(Throughput::Bytes(u64::from(SIZE)));
    group.bench_function("plain", |b| {
        let seed = immediate_seed.get_or_init(|| make_seed(Duration::ZERO));
        b.iter(|| {
            black_box(
                runtime
                    .block_on(fetcher.fetch_range(seed, &paths, range))
                    .unwrap(),
            )
        });
    });
    group.bench_function("unlimited_with_quota_checks", |b| {
        let seed = immediate_seed.get_or_init(|| make_seed(Duration::ZERO));
        b.iter(|| {
            black_box(
                runtime
                    .block_on(fetcher.fetch_range_throttled(
                        seed,
                        &paths,
                        range,
                        Unlimited {
                            limit: black_box(&limit),
                            downloaded: &downloaded,
                            webseed_downloaded: &webseed_downloaded,
                        },
                    ))
                    .unwrap(),
            )
        });
    });
    #[cfg(target_os = "macos")]
    group.bench_function("bound_sequential_ranges", |b| {
        use nt_net::binding::{Binding, NetworkInterface};
        let binding = Binding::resolve(&NetworkInterface::Address(
            std::net::Ipv4Addr::LOCALHOST.into(),
        ))
        .unwrap();
        let bound = Fetcher::with_binding(
            FetchConfig {
                address_filter: AddressFilter::AllowLocal,
                ..FetchConfig::default()
            },
            binding,
        )
        .unwrap();
        let seed = immediate_seed.get_or_init(|| make_seed(Duration::ZERO));
        b.iter(|| {
            black_box(
                runtime
                    .block_on(bound.fetch_range(seed, &paths, range))
                    .unwrap(),
            )
        });
    });
    group.sample_size(10);
    // Reproduce the old HTTP request pattern with the same server and plentiful quota.
    group.bench_function("subrange_baseline_with_50ms_response_delay", |b| {
        let seed = delayed_seed.get_or_init(|| make_seed(Duration::from_millis(50)));
        b.iter(|| {
            runtime.block_on(async {
                for part in &subranges.requests {
                    black_box(fetcher.fetch_range(seed, &paths, part).await.unwrap());
                }
            });
        });
    });
    group.bench_function("limited_with_50ms_response_delay", |b| {
        let seed = delayed_seed.get_or_init(|| make_seed(Duration::from_millis(50)));
        b.iter(|| {
            black_box(
                runtime
                    .block_on(fetcher.fetch_range_throttled(seed, &paths, range, PlentifulQuota))
                    .unwrap(),
            )
        });
    });
    group.finish();
}

criterion_group!(benches, webseed_fetch);
criterion_main!(benches);
