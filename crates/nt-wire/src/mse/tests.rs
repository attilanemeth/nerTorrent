#![allow(
    clippy::unwrap_used,
    reason = "Fail the test on an unexpected handshake result"
)]

use proptest::prelude::*;

use super::*;
use crate::Reserved;

const HASH: Id20 = Id20([0x41; 20]);
const ALICE_KEY: [u8; 20] = [0x13; 20];
const BOB_KEY: [u8; 20] = [0x42; 20];
const PROVIDE_BYTE: usize = 2 * Id20::LEN + VC.len() + 3;
const ENCRYPTED_PAD_C_LEN: usize = PROVIDE_BYTE + 1;

fn lookup(digest: Id20) -> Option<Id20> {
    [Id20([0x44; 20]), HASH]
        .into_iter()
        .find(|&hash| skey_digest(hash) == digest)
}

fn bt_handshake() -> [u8; Handshake::LEN] {
    Handshake {
        reserved: Reserved::NONE,
        info_hash: HASH,
        peer_id: Id20([0x42; 20]),
    }
    .to_bytes()
}

fn mse_result(result: Option<ResponderOutcome>) -> MseOutcome {
    let Some(ResponderOutcome::Mse(outcome)) = result else {
        panic!("expected a completed MSE handshake, got {result:?}");
    };
    outcome
}

fn deliver<T>(
    message: &[u8],
    trailing: &[u8],
    chunk_sizes: &[usize],
    input: &mut BytesMut,
    mut feed: impl FnMut(&mut BytesMut) -> Result<Option<T>, MseError>,
) -> Result<Option<T>, MseError> {
    let mut offset = 0;
    for size in chunk_sizes.iter().cycle() {
        let end = (offset + size).min(message.len());
        input.put_slice(&message[offset..end]);
        if end == message.len() {
            input.put_slice(trailing);
            return feed(input);
        }
        assert!(
            feed(input)?.is_none(),
            "completed before the final fragment"
        );
        assert!(input.len() <= MAX_PADDING_LEN + 1);
        offset = end;
    }
    unreachable!("the chunk schedule must be nonempty")
}

fn round_trip(
    padding: [Bytes; 4],
    ia: Bytes,
    sizes: &[usize],
    policy: Policy,
    plaintext_only_offer: bool,
) {
    let [pad_a, pad_b, pad_c, pad_d] = padding;
    let mut from_alice = BytesMut::new();
    let mut from_bob = BytesMut::new();
    let mut alice = Initiator::start(
        policy,
        ALICE_KEY,
        HASH,
        &pad_a,
        pad_c,
        ia.clone(),
        &mut from_alice,
    )
    .unwrap();
    let mut bob = Responder::new(policy, BOB_KEY, pad_b, pad_d).unwrap();
    let mut alice_input = BytesMut::new();
    let mut bob_input = BytesMut::new();
    assert!(
        deliver(&from_alice, &[], sizes, &mut bob_input, |input| {
            bob.feed(input, &mut from_bob, lookup)
        })
        .unwrap()
        .is_none()
    );
    from_alice.clear();
    assert!(
        deliver(&from_bob, &[], sizes, &mut alice_input, |input| {
            alice.feed(input, &mut from_alice)
        })
        .unwrap()
        .is_none()
    );
    from_bob.clear();
    if plaintext_only_offer {
        // Simulate an initiator that offers only plaintext by clearing the encrypted RC4 bit.
        from_alice[PROVIDE_BYTE] ^= RC4 as u8;
    }
    let plain = plaintext_only_offer || policy == Policy::PreferPlaintext;
    let mut bob_result = mse_result(
        deliver(&from_alice, &[], sizes, &mut bob_input, |input| {
            bob.feed(input, &mut from_bob, lookup)
        })
        .unwrap(),
    );
    assert!(bob_input.is_empty());
    assert_eq!(bob_result.info_hash, HASH);
    assert_eq!(bob_result.ia, ia);
    assert!(bob_result.leftover_plaintext.is_empty());
    assert_eq!(bob_result.cipher.is_none(), plain);

    let first_payload = bt_handshake();
    let mut in_same_read = first_payload;
    if let Some(cipher) = &mut bob_result.cipher {
        cipher.encrypt.apply(&mut in_same_read);
    }
    from_alice.clear();
    let alice_result = deliver(&from_bob, &in_same_read, sizes, &mut alice_input, |input| {
        alice.feed(input, &mut from_alice)
    })
    .unwrap()
    .unwrap();
    assert!(alice_input.is_empty());
    assert!(from_alice.is_empty());
    assert_eq!(alice_result.info_hash, HASH);
    assert_eq!(alice_result.leftover_plaintext.as_ref(), &first_payload);
    assert!(alice_result.ia.is_empty());
    assert_eq!(alice_result.cipher.is_none(), plain);

    if let (Some(mut alice_cipher), Some(mut bob_cipher)) = (alice_result.cipher, bob_result.cipher)
    {
        for (send, receive) in [
            (&mut alice_cipher.encrypt, &mut bob_cipher.decrypt),
            (&mut bob_cipher.encrypt, &mut alice_cipher.decrypt),
        ] {
            let mut data = BytesMut::from(&b"bitfield and piece data after the handshake"[..]);
            let original = data.clone();
            send.apply(&mut data);
            assert_ne!(data, original);
            for chunk in data.chunks_mut(7) {
                receive.apply(chunk);
            }
            assert_eq!(data, original);
        }
    }
}

proptest! {
    #[test]
    fn incremental_round_trip(
        padding in prop::array::uniform4(prop::collection::vec(any::<u8>(), 0..=MAX_PADDING_LEN)),
        ia_len in 0..=MAX_INITIAL_PAYLOAD_LEN,
        sizes in prop::collection::vec(1usize..=512, 1..32),
        plaintext_only_offer in any::<bool>(),
    ) {
        let padding = padding.map(Bytes::from);
        let ia = Bytes::copy_from_slice(&bt_handshake()[..ia_len]);
        round_trip(padding.clone(), ia.clone(), &sizes, Policy::Enabled, plaintext_only_offer);
        round_trip(padding, ia, &sizes, Policy::PreferPlaintext, false);
    }

    #[test]
    fn arbitrary_input_to_responder_never_panics(
        data in prop::collection::vec(any::<u8>(), 0..2048),
        size in 1usize..=512,
        policy in prop_oneof![
            Just(Policy::Disabled), Just(Policy::Enabled), Just(Policy::Forced),
            Just(Policy::PreferPlaintext),
        ],
    ) {
        let mut bob = Responder::new(policy, BOB_KEY, Bytes::new(), Bytes::new()).unwrap();
        let mut input = BytesMut::new();
        let mut output = BytesMut::new();
        for chunk in data.chunks(size) {
            input.put_slice(chunk);
            if !matches!(bob.feed(&mut input, &mut output, lookup), Ok(None)) {
                break;
            }
            prop_assert!(input.len() <= MAX_PADDING_LEN + 1);
        }
    }
}

#[test]
fn exact_padding_limit_and_one_byte_fragments() {
    for (padding, ia_len) in [
        (MAX_PADDING_LEN - 1, MAX_INITIAL_PAYLOAD_LEN - 1),
        (MAX_PADDING_LEN, MAX_INITIAL_PAYLOAD_LEN),
    ] {
        round_trip(
            std::array::from_fn(|i| Bytes::from(vec![i as u8; padding])),
            Bytes::copy_from_slice(&bt_handshake()[..ia_len]),
            &[1],
            Policy::Enabled,
            false,
        );
    }
    round_trip(
        std::array::from_fn(|_| Bytes::new()),
        Bytes::new(),
        &[1],
        Policy::Enabled,
        true,
    );
}

#[test]
fn independent_wire_vector_with_trailing_data_on_both_roles() {
    // Built using Python's pow, hashlib and a separate ARC4 implementation.
    const OFFER_LEN: usize = 59;
    const OFFER_AND_PAYLOAD: &[u8] = b"\
        \xa6\x18\x44\x36\x40\x39\xcf\xe0\xfe\xab\x10\x27\x8e\xc6\xeb\x4e\
        \x4f\x02\xe7\xe8\xa7\xf5\x52\xfa\x74\xc1\xd6\x5f\xe1\xa6\xed\x08\
        \x89\x72\x52\x87\x75\x07\x5e\x9a\xc8\x0e\xf2\x06\x25\xec\xd9\x0b\
        \xc0\x65\x92\x8f\x5a\x30\xb0\x5d\xab\xfa\x04\x9b\xfe\xed\x11\x3d\
        \xe2\x36";
    const REPLY_LEN: usize = 16;
    const REPLY_AND_PAYLOAD: &[u8] = b"\
        \xc9\x47\x32\x98\x5a\xbd\x74\x1c\xe0\x77\x1d\x8e\x16\x1d\x79\xd3\
        \xf3\x72\x38\x8f\x4c\x5d\x35";
    let mut a_key = [0; 20];
    a_key[19] = 3;
    let mut b_key = [0; 20];
    b_key[19] = 5;
    let mut a_wire = BytesMut::new();
    let mut b_wire = BytesMut::new();
    let mut alice = Initiator::start(
        Policy::Forced,
        a_key,
        HASH,
        b"aaa",
        Bytes::from_static(b"c"),
        Bytes::from_static(b"ia"),
        &mut a_wire,
    )
    .unwrap();
    let mut bob = Responder::new(
        Policy::Forced,
        b_key,
        Bytes::from_static(b"bbbb"),
        Bytes::from_static(b"dd"),
    )
    .unwrap();
    assert!(
        bob.feed(&mut a_wire, &mut b_wire, lookup)
            .unwrap()
            .is_none()
    );
    // Each receive buffer retains the unconfirmed padding from the first flight.
    assert_eq!(a_wire.as_ref(), b"aaa");
    assert!(alice.feed(&mut b_wire, &mut a_wire).unwrap().is_none());
    assert_eq!(b_wire.as_ref(), b"bbbb");
    assert_eq!(&a_wire[b"aaa".len()..], &OFFER_AND_PAYLOAD[..OFFER_LEN]);
    a_wire.put_slice(&OFFER_AND_PAYLOAD[OFFER_LEN..]);
    let bob_result = mse_result(bob.feed(&mut a_wire, &mut b_wire, lookup).unwrap());
    assert_eq!(&b_wire[b"bbbb".len()..], &REPLY_AND_PAYLOAD[..REPLY_LEN]);
    assert_eq!(bob_result.ia.as_ref(), b"ia");
    assert_eq!(bob_result.leftover_plaintext.as_ref(), b"after a");
    b_wire.put_slice(&REPLY_AND_PAYLOAD[REPLY_LEN..]);
    let alice_result = alice.feed(&mut b_wire, &mut a_wire).unwrap().unwrap();
    assert_eq!(alice_result.leftover_plaintext.as_ref(), b"after b");
}

struct Negotiation {
    alice: Initiator,
    bob: Responder,
    to_alice: BytesMut,
    to_bob: BytesMut,
}

impl Negotiation {
    fn new(alice_policy: Policy, bob_policy: Policy) -> Self {
        Self::with_padding(alice_policy, bob_policy, &[], Bytes::new()).unwrap()
    }

    fn with_padding(
        alice_policy: Policy,
        bob_policy: Policy,
        pad_a: &[u8],
        pad_b: Bytes,
    ) -> Result<Self, MseError> {
        let mut to_bob = BytesMut::new();
        let alice = Initiator::start(
            alice_policy,
            ALICE_KEY,
            HASH,
            pad_a,
            Bytes::new(),
            Bytes::new(),
            &mut to_bob,
        )?;
        let bob = Responder::new(bob_policy, BOB_KEY, pad_b, Bytes::new()).unwrap();
        Self::exchange_keys(alice, bob, to_bob)
    }

    fn exchange_keys(
        mut alice: Initiator,
        mut bob: Responder,
        mut to_bob: BytesMut,
    ) -> Result<Self, MseError> {
        let mut to_alice = BytesMut::new();
        assert!(bob.feed(&mut to_bob, &mut to_alice, lookup)?.is_none());
        assert!(alice.feed(&mut to_alice, &mut to_bob)?.is_none());
        Ok(Self {
            alice,
            bob,
            to_alice,
            to_bob,
        })
    }

    fn feed_bob(&mut self) -> Result<Option<ResponderOutcome>, MseError> {
        self.bob.feed(&mut self.to_bob, &mut self.to_alice, lookup)
    }

    fn feed_alice(&mut self) -> Result<Option<MseOutcome>, MseError> {
        self.alice.feed(&mut self.to_alice, &mut self.to_bob)
    }
}

fn plaintext_stream_initiator() -> Negotiation {
    let mut to_bob = BytesMut::new();
    let alice = Initiator::start_plaintext_stream(
        ALICE_KEY,
        HASH,
        &[],
        Bytes::new(),
        Bytes::copy_from_slice(&bt_handshake()),
        &mut to_bob,
    )
    .unwrap();
    let bob = Responder::new(Policy::Enabled, BOB_KEY, Bytes::new(), Bytes::new()).unwrap();
    Negotiation::exchange_keys(alice, bob, to_bob).unwrap()
}

fn plaintext_stream_responder(alice_policy: Policy) -> Negotiation {
    let mut to_bob = BytesMut::new();
    let alice = Initiator::start(
        alice_policy,
        ALICE_KEY,
        HASH,
        &[],
        Bytes::new(),
        Bytes::new(),
        &mut to_bob,
    )
    .unwrap();
    let bob = Responder::new_plaintext_stream(BOB_KEY, Bytes::new(), Bytes::new()).unwrap();
    Negotiation::exchange_keys(alice, bob, to_bob).unwrap()
}

#[test]
fn plaintext_stream_only_negotiates_plaintext_in_both_roles() {
    for (mut peer, expected_ia) in [
        (plaintext_stream_initiator(), &bt_handshake()[..]),
        (plaintext_stream_responder(Policy::Enabled), &[][..]),
    ] {
        let bob = mse_result(peer.feed_bob().unwrap());
        assert_eq!(bob.ia.as_ref(), expected_ia);
        assert!(bob.cipher.is_none());

        peer.to_alice.put_slice(b"plaintext stream");
        let alice = peer.feed_alice().unwrap().unwrap();
        assert!(alice.cipher.is_none());
        assert_eq!(alice.leftover_plaintext.as_ref(), b"plaintext stream");
    }
}

#[test]
fn plaintext_stream_only_rejects_rc4_offer_and_selection() {
    let mut peer = plaintext_stream_responder(Policy::Forced);
    assert_eq!(
        peer.feed_bob().unwrap_err(),
        MseError::UnsupportedMethod(RC4)
    );
    assert!(peer.to_alice.is_empty());

    let mut peer = plaintext_stream_initiator();
    assert!(mse_result(peer.feed_bob().unwrap()).cipher.is_none());
    // Change the encrypted selection from plaintext to RC4 without changing the cipher state.
    peer.to_alice[VC.len() + 3] ^= BOTH_METHODS as u8;
    assert_eq!(
        peer.feed_alice().unwrap_err(),
        MseError::UnsupportedMethod(RC4)
    );
}

#[test]
fn plaintext_stream_only_requires_mse_inbound() {
    let mut bob = Responder::new_plaintext_stream(BOB_KEY, Bytes::new(), Bytes::new()).unwrap();
    let mut input = BytesMut::from(&bt_handshake()[..]);
    let mut output = BytesMut::new();
    assert_eq!(
        bob.feed(&mut input, &mut output, lookup).unwrap_err(),
        MseError::PlaintextForbidden
    );
    assert!(output.is_empty());
}

fn prefix_noise(input: &mut BytesMut, len: usize) {
    let mut with_noise = BytesMut::zeroed(len);
    with_noise.unsplit(input.split());
    *input = with_noise;
}

#[test]
fn rejects_unrecognized_info_hash_and_is_terminal() {
    let mut peer = Negotiation::new(Policy::Enabled, Policy::Enabled);
    assert_eq!(
        peer.bob
            .feed(&mut peer.to_bob, &mut peer.to_alice, |_| None)
            .unwrap_err(),
        MseError::UnknownInfoHash
    );
    assert_eq!(peer.feed_bob().unwrap_err(), MseError::Finished);
}

#[test]
fn rejects_markers_beyond_padding_limit() {
    let mut peer = Negotiation::with_padding(
        Policy::Enabled,
        Policy::Enabled,
        &[0; MAX_PADDING_LEN],
        Bytes::new(),
    )
    .unwrap();
    prefix_noise(&mut peer.to_bob, 1);
    assert_eq!(peer.feed_bob().unwrap_err(), MseError::InvalidSync);

    let mut peer = Negotiation::with_padding(
        Policy::Enabled,
        Policy::Enabled,
        &[],
        Bytes::from(vec![0; MAX_PADDING_LEN]),
    )
    .unwrap();
    let _ = mse_result(peer.feed_bob().unwrap());
    prefix_noise(&mut peer.to_alice, 1);
    assert_eq!(peer.feed_alice().unwrap_err(), MseError::InvalidSync);
    assert_eq!(peer.feed_alice().unwrap_err(), MseError::Finished);
}

#[test]
fn responder_rejects_incorrect_verification_constant() {
    let mut peer = Negotiation::new(Policy::Enabled, Policy::Enabled);
    peer.to_bob[2 * Id20::LEN] ^= 1;
    assert_eq!(peer.feed_bob().unwrap_err(), MseError::InvalidSync);
}

#[test]
fn forced_policy_rejects_plaintext_offer_and_selection() {
    let mut peer = Negotiation::new(Policy::Enabled, Policy::Forced);
    peer.to_bob[PROVIDE_BYTE] ^= RC4 as u8;
    assert_eq!(
        peer.feed_bob().unwrap_err(),
        MseError::UnsupportedMethod(PLAINTEXT)
    );

    let mut peer = Negotiation::new(Policy::Forced, Policy::Enabled);
    peer.to_bob[PROVIDE_BYTE] ^= (PLAINTEXT | RC4) as u8;
    assert!(mse_result(peer.feed_bob().unwrap()).cipher.is_none());
    assert_eq!(
        peer.feed_alice().unwrap_err(),
        MseError::UnsupportedMethod(PLAINTEXT)
    );
}

#[test]
fn rejects_selection_with_multiple_methods() {
    let mut peer = Negotiation::new(Policy::Enabled, Policy::Enabled);
    let _ = mse_result(peer.feed_bob().unwrap());
    peer.to_alice[VC.len() + 3] ^= PLAINTEXT as u8;
    assert_eq!(
        peer.feed_alice().unwrap_err(),
        MseError::UnsupportedMethod(PLAINTEXT | RC4)
    );
}

#[test]
fn rejects_oversized_padding_and_initial_payload_before_their_bodies() {
    let oversized = MAX_PADDING_LEN + 1;
    let mut peer = Negotiation::new(Policy::Enabled, Policy::Enabled);
    peer.to_bob[ENCRYPTED_PAD_C_LEN] ^= 2;
    peer.to_bob[ENCRYPTED_PAD_C_LEN + 1] ^= 1;
    assert_eq!(
        peer.feed_bob().unwrap_err(),
        MseError::PaddingTooLong(oversized)
    );

    let mut peer = Negotiation::new(Policy::Enabled, Policy::Enabled);
    let _ = mse_result(peer.feed_bob().unwrap());
    peer.to_alice[VC.len() + 4] ^= 2;
    peer.to_alice[VC.len() + 5] ^= 1;
    assert_eq!(
        peer.feed_alice().unwrap_err(),
        MseError::PaddingTooLong(oversized)
    );

    let mut peer = Negotiation::new(Policy::Enabled, Policy::Enabled);
    let oversized = MAX_INITIAL_PAYLOAD_LEN + 1;
    peer.to_bob[ENCRYPTED_PAD_C_LEN + 3] ^= oversized as u8;
    assert_eq!(
        peer.feed_bob().unwrap_err(),
        MseError::InitialPayloadTooLong(oversized)
    );
}

#[test]
fn validates_local_input_before_emitting_any_bytes() {
    let mut output = BytesMut::new();
    let pad = Bytes::from(vec![0; MAX_PADDING_LEN + 1]);
    for (pad_a, pad_c) in [(pad.as_ref(), Bytes::new()), (&[][..], pad.clone())] {
        assert_eq!(
            Initiator::start(
                Policy::Enabled,
                ALICE_KEY,
                HASH,
                pad_a,
                pad_c,
                Bytes::new(),
                &mut output
            )
            .unwrap_err(),
            MseError::PaddingTooLong(pad.len())
        );
    }
    for (pad_b, pad_d) in [(pad.clone(), Bytes::new()), (Bytes::new(), pad.clone())] {
        assert_eq!(
            Responder::new(Policy::Enabled, BOB_KEY, pad_b, pad_d).unwrap_err(),
            MseError::PaddingTooLong(pad.len())
        );
    }
    let ia = Bytes::from(vec![0; MAX_INITIAL_PAYLOAD_LEN + 1]);
    assert_eq!(
        Initiator::start(
            Policy::Enabled,
            ALICE_KEY,
            HASH,
            &[],
            Bytes::new(),
            ia.clone(),
            &mut output
        )
        .unwrap_err(),
        MseError::InitialPayloadTooLong(ia.len())
    );
    assert_eq!(
        Initiator::start(
            Policy::Disabled,
            ALICE_KEY,
            HASH,
            &[],
            Bytes::new(),
            Bytes::new(),
            &mut output
        )
        .unwrap_err(),
        MseError::Disabled
    );
    assert!(output.is_empty());
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum StreamMode {
    DirectPlaintext,
    MsePlaintext,
    MseRc4,
}

fn negotiate(alice_policy: Policy, bob_policy: Policy) -> Result<StreamMode, MseError> {
    if alice_policy == Policy::Disabled {
        let bob_key = if bob_policy == Policy::Disabled {
            [0; 20]
        } else {
            BOB_KEY
        };
        let mut bob = Responder::new(bob_policy, bob_key, Bytes::new(), Bytes::new())?;
        let handshake = bt_handshake();
        let mut to_bob = BytesMut::from(&handshake[..19]);
        let mut to_alice = BytesMut::new();
        assert!(bob.feed(&mut to_bob, &mut to_alice, lookup)?.is_none());
        to_bob.put_slice(&handshake[19..]);
        let result = bob.feed(&mut to_bob, &mut to_alice, lookup);
        assert!(to_alice.is_empty());
        assert!(matches!(result?, Some(ResponderOutcome::Plaintext)));
        assert_eq!(
            Handshake::decode(&mut to_bob).unwrap().unwrap().to_bytes(),
            handshake
        );
        assert!(to_bob.is_empty());
        return Ok(StreamMode::DirectPlaintext);
    }

    let mut peer = Negotiation::with_padding(alice_policy, bob_policy, &[], Bytes::new())?;
    let bob_result = mse_result(peer.feed_bob()?);
    let alice_result = peer.feed_alice()?.unwrap();
    let uses_rc4 = alice_result.cipher.is_some();
    assert_eq!(bob_result.cipher.is_some(), uses_rc4);
    Ok(if uses_rc4 {
        StreamMode::MseRc4
    } else {
        StreamMode::MsePlaintext
    })
}

#[test]
fn negotiation_matrix() {
    use Policy::{Disabled, Enabled, Forced, PreferPlaintext};
    use StreamMode::{DirectPlaintext, MsePlaintext, MseRc4};

    let policies = [Disabled, Enabled, PreferPlaintext, Forced];
    let direct = Ok(DirectPlaintext);
    let plaintext = Ok(MsePlaintext);
    let rc4 = Ok(MseRc4);
    let disabled = Err(MseError::Disabled);
    let expected = [
        [direct, direct, direct, Err(MseError::PlaintextForbidden)],
        [disabled, rc4, plaintext, rc4],
        [disabled, rc4, plaintext, rc4],
        [disabled, rc4, rc4, rc4],
    ];
    for (alice_policy, row) in policies.into_iter().zip(expected) {
        for (bob_policy, expected_mode) in policies.into_iter().zip(row) {
            assert_eq!(
                negotiate(alice_policy, bob_policy),
                expected_mode,
                "initiator {alice_policy:?}, responder {bob_policy:?}"
            );
        }
    }
}
