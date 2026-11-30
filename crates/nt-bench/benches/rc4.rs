//! MSE/PE RC4 throughput with a continuously advancing stream.
//!
//! Save a Criterion baseline with `cargo bench -p nt-bench --bench rc4 -- --save-baseline before`,
//! then compare with `cargo bench -p nt-bench --bench rc4 -- --baseline before`.

use std::hint::black_box;

use bytes::{Bytes, BytesMut};
use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use nt_core::Id20;
use nt_wire::mse::{Cipher, Initiator, Policy, Responder, skey_digest};

fn negotiated_cipher() -> Cipher {
    let info_hash = Id20([0x41; 20]);
    let digest = skey_digest(info_hash);
    let lookup = |key| (key == digest).then_some(info_hash);
    let mut to_responder = BytesMut::new();
    let mut to_initiator = BytesMut::new();
    let mut initiator = Initiator::start(
        Policy::Forced,
        [0x13; 20],
        info_hash,
        &[],
        Bytes::new(),
        Bytes::new(),
        &mut to_responder,
    )
    .expect("start the initiator");
    let mut responder = Responder::new(Policy::Forced, [0x42; 20], Bytes::new(), Bytes::new())
        .expect("start the responder");
    let _ = responder
        .feed(&mut to_responder, &mut to_initiator, lookup)
        .expect("exchange the responder's public key");
    let _ = initiator
        .feed(&mut to_initiator, &mut to_responder)
        .expect("offer RC4");
    let _ = responder
        .feed(&mut to_responder, &mut to_initiator, lookup)
        .expect("select RC4");
    initiator
        .feed(&mut to_initiator, &mut to_responder)
        .expect("finish the MSE handshake")
        .expect("complete handshake")
        .cipher
        .expect("negotiated RC4")
        .encrypt
}

fn rc4(c: &mut Criterion) {
    let mut group = c.benchmark_group("rc4");
    for (size, label) in [(16 * 1024, "16 KiB"), (1024 * 1024, "1 MiB")] {
        group.throughput(Throughput::BytesDecimal(size as u64));
        group.bench_function(BenchmarkId::new("apply", label), |b| {
            let mut data = vec![0; size];
            let mut cipher = negotiated_cipher();
            b.iter(|| cipher.apply(black_box(data.as_mut_slice())));
        });
    }
    group.finish();
}

criterion_group!(benches, rc4);
criterion_main!(benches);
