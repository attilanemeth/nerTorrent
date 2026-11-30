#![no_main]
#![forbid(unsafe_code)]

use libfuzzer_sys::fuzz_target;
use nt_core::Id32;
use nt_wire::bytes::{Buf, Bytes, BytesMut};
use nt_wire::v2hash::{
    HASH_REJECT, HASH_REQUEST, HASHES, HashMessage, HashRequest, Hashes, decode, encode,
};
use nt_wire::{Decoder, Message};

const FIELDS_LEN: usize = 4 * size_of::<u32>();

fuzz_target!(|data: &[u8]| {
    let Some((root, rest)) = data.split_first_chunk::<{ Id32::LEN }>() else {
        return;
    };
    let Some((fields, hashes)) = rest.split_first_chunk::<FIELDS_LEN>() else {
        return;
    };

    // Construct messages directly so the encoder also receives invalid fields and lengths.
    let mut fields = fields.as_slice();
    let request = HashRequest {
        pieces_root: Id32(*root),
        base_layer: fields.get_u32(),
        index: fields.get_u32(),
        length: fields.get_u32(),
        proof_layers: fields.get_u32(),
    };
    let response = Hashes {
        request,
        hashes: Bytes::copy_from_slice(hashes),
    };
    let header = &data[..Id32::LEN + FIELDS_LEN];
    for (expected_id, message, expected_payload) in [
        (HASH_REQUEST, HashMessage::Request(request), header),
        (HASHES, HashMessage::Hashes(response), data),
        (HASH_REJECT, HashMessage::Reject(request), header),
    ] {
        let mut frame = BytesMut::new();
        if encode(&message, &mut frame).is_err() {
            assert!(frame.is_empty());
            continue;
        }
        let Some(Message::Unknown { id, payload }) = Decoder::default()
            .decode(&mut frame)
            .expect("the encoder must produce a valid peer frame")
        else {
            panic!("expected a complete BEP 52 peer frame");
        };
        assert!(frame.is_empty());
        assert_eq!(id, expected_id);
        assert_eq!(payload.as_ref(), expected_payload);
        assert_eq!(decode(id, payload), Ok(message));
    }
});
