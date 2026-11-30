#![no_main]
#![forbid(unsafe_code)]

use libfuzzer_sys::fuzz_target;
use nt_core::Id20;
use nt_wire::bytes::{Bytes, BytesMut};
use nt_wire::mse::{Initiator, Policy, Responder, skey_digest};

fuzz_target!(|data: &[u8]| {
    let Some((&control, data)) = data.split_first() else {
        return;
    };
    // Bits 0-1 pick the standard policy; bit 2 selects the plaintext-only constructors.
    let policy = match control & 3 {
        0 => Policy::Enabled,
        2 => Policy::PreferPlaintext,
        _ => Policy::Forced,
    };
    let plaintext_only = control & 4 != 0;
    let chunk_size = usize::from(control >> 3) + 1;
    let info_hash = Id20([0x41; 20]);
    let digest = skey_digest(info_hash);
    let mut input = BytesMut::new();
    let mut output = BytesMut::new();

    let responder = if plaintext_only {
        Responder::new_plaintext_stream([0x23; 20], Bytes::new(), Bytes::new())
    } else {
        Responder::new(policy, [0x23; 20], Bytes::new(), Bytes::new())
    };
    let Ok(mut responder) = responder else {
        return;
    };
    for chunk in data.chunks(chunk_size) {
        input.extend_from_slice(chunk);
        let result = responder.feed(&mut input, &mut output, |hash| {
            (hash == digest).then_some(info_hash)
        });
        if !matches!(result, Ok(None)) {
            break;
        }
        output.clear();
    }

    input.clear();
    output.clear();
    let initiator = if plaintext_only {
        Initiator::start_plaintext_stream(
            [0x35; 20],
            info_hash,
            &[],
            Bytes::new(),
            Bytes::new(),
            &mut output,
        )
    } else {
        Initiator::start(
            policy,
            [0x35; 20],
            info_hash,
            &[],
            Bytes::new(),
            Bytes::new(),
            &mut output,
        )
    };
    let Ok(mut initiator) = initiator else {
        return;
    };
    output.clear();
    for chunk in data.chunks(chunk_size) {
        input.extend_from_slice(chunk);
        if !matches!(initiator.feed(&mut input, &mut output), Ok(None)) {
            break;
        }
        output.clear();
    }
});
