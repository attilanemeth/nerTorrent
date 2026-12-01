//! Wall time for a burst of 64 concurrent MSE initiator DH steps on a warm session.
//! Run with `cargo bench -p nt-bench --bench mse_burst -- --quick`.

use std::hint::black_box;
use std::sync::Arc;

use bytes::{Bytes, BytesMut};
use criterion::{Criterion, Throughput, criterion_group, criterion_main};
use nt_core::Id20;
use nt_session::BenchMsePool;
use nt_wire::mse::{Initiator, Policy};
use tokio::sync::Semaphore;
use tokio::task::JoinSet;

const BURST: u8 = 64;
const SLOTS: usize = 4;

fn opener(index: u8) -> BytesMut {
    let mut key = [0x13; 20];
    key[19] = index;
    let mut out = BytesMut::with_capacity(1024);
    let init = Initiator::start(
        Policy::Forced,
        key,
        Id20([0x41; 20]),
        &[],
        Bytes::new(),
        Bytes::new(),
        &mut out,
    )
    .expect("valid MSE opener");
    black_box(init);
    out
}

#[derive(Clone)]
enum Dispatch {
    Pool(Arc<BenchMsePool>),
    Blocking(Arc<Semaphore>),
}

impl Dispatch {
    async fn burst(&self) {
        let mut jobs = JoinSet::new();
        for index in 0..BURST {
            let dispatch = self.clone();
            jobs.spawn(async move {
                match dispatch {
                    Self::Pool(pool) => pool
                        .offload(move || opener(index))
                        .await
                        .expect("open pool"),
                    Self::Blocking(limit) => {
                        let permit = limit.acquire_owned().await.expect("open semaphore");
                        tokio::task::spawn_blocking(move || {
                            let _permit = permit;
                            opener(index)
                        })
                        .await
                        .expect("DH step completed")
                    }
                }
            });
        }
        while let Some(key) = jobs.join_next().await {
            black_box(key.expect("completed opener"));
        }
    }
}

fn mse_burst(c: &mut Criterion) {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .build()
        .expect("runtime");
    let mut group = c.benchmark_group("mse_64_openers");
    group.throughput(Throughput::Elements(u64::from(BURST)));
    for (name, dispatch) in [
        (
            "dedicated",
            Dispatch::Pool(Arc::new(BenchMsePool::new(SLOTS).expect("valid limit"))),
        ),
        (
            "spawn_blocking",
            Dispatch::Blocking(Arc::new(Semaphore::new(SLOTS))),
        ),
    ] {
        runtime.block_on(dispatch.burst());
        group.bench_function(name, |b| b.iter(|| runtime.block_on(dispatch.burst())));
    }
    group.finish();
}

criterion_group!(benches, mse_burst);
criterion_main!(benches);
