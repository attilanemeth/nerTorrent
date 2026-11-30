use std::fmt;

use bytes::{Buf, BufMut, Bytes, BytesMut};
use nt_core::Id20;
use num_bigint::BigUint;

use crate::PROTOCOL_STRING;

use super::crypto::{check_private_key, public_key, req1, shared_secret, xor_req3};
use super::{
    HandshakePolicy, METHOD_AND_LEN, MseError, MseOutcome, PUBLIC_KEY_LEN, Policy, Rc4Pair, VC,
    check_ia, check_padding, find_sync, finish, read_array, read_method_and_len, write_header,
};

const BT_PREFIX_LEN: usize = 1 + PROTOCOL_STRING.len();

/// The result of accepting an incoming MSE or plaintext BitTorrent handshake.
#[derive(Debug)]
#[allow(
    clippy::large_enum_variant,
    reason = "Keep the directional ciphers inline for handoff"
)]
pub enum ResponderOutcome {
    /// The input is a plaintext BitTorrent handshake. Its bytes are still in the input buffer.
    Plaintext,
    /// An MSE handshake completed with the negotiated stream method.
    Mse(MseOutcome),
}

/// The incoming side of an MSE handshake, with direct BitTorrent detection.
pub struct Responder {
    policy: HandshakePolicy,
    state: Option<State>,
}

enum State {
    Detect {
        private_key: [u8; 20],
        pad_b: Bytes,
        pad_d: Bytes,
    },
    PublicKey {
        private_key: [u8; 20],
        pad_b: Bytes,
        pad_d: Bytes,
    },
    Sync {
        secret: [u8; PUBLIC_KEY_LEN],
        marker: [u8; Id20::LEN],
        skipped: usize,
        pad_d: Bytes,
    },
    InfoHash {
        secret: [u8; PUBLIC_KEY_LEN],
        pad_d: Bytes,
    },
    Header {
        cipher: Rc4Pair,
        info_hash: Id20,
        pad_d: Bytes,
    },
    Padding {
        reply: Reply,
        len: usize,
    },
    InitialPayload {
        reply: Reply,
        len: usize,
    },
}

struct Reply {
    cipher: Rc4Pair,
    info_hash: Id20,
    method: u32,
    pad_d: Bytes,
}

impl State {
    fn field_len(&self) -> usize {
        match self {
            Self::Detect { .. } => BT_PREFIX_LEN,
            Self::PublicKey { .. } => PUBLIC_KEY_LEN,
            Self::Sync { .. } | Self::InfoHash { .. } => Id20::LEN,
            Self::Header { .. } => VC.len() + METHOD_AND_LEN,
            Self::Padding { len, .. } => len + 2,
            Self::InitialPayload { len, .. } => *len,
        }
    }
}

impl fmt::Debug for Responder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Responder")
            .field("policy", &self.policy)
            .finish_non_exhaustive()
    }
}

impl Responder {
    /// Prepares to detect a direct BitTorrent handshake or start an incoming MSE handshake.
    ///
    /// Supply a fresh 160-bit private exponent and arbitrary padding up to 512 bytes each.
    /// With [`Policy::Disabled`], the exponent is unused and can be zero.
    pub fn new(
        policy: Policy,
        private_key: [u8; 20],
        pad_b: Bytes,
        pad_d: Bytes,
    ) -> Result<Self, MseError> {
        Self::new_with_policy(HandshakePolicy::Standard(policy), private_key, pad_b, pad_d)
    }

    /// Requires an incoming MSE handshake and selects only a plaintext stream.
    ///
    /// Direct BitTorrent handshakes and offers without plaintext are rejected.
    /// The private key and padding follow the rules of [`Self::new`].
    pub fn new_plaintext_stream(
        private_key: [u8; 20],
        pad_b: Bytes,
        pad_d: Bytes,
    ) -> Result<Self, MseError> {
        Self::new_with_policy(
            HandshakePolicy::PlaintextStreamOnly,
            private_key,
            pad_b,
            pad_d,
        )
    }

    fn new_with_policy(
        policy: HandshakePolicy,
        private_key: [u8; 20],
        pad_b: Bytes,
        pad_d: Bytes,
    ) -> Result<Self, MseError> {
        if policy.methods() != 0 {
            check_private_key(&private_key)?;
        }
        check_padding(pad_b.len())?;
        check_padding(pad_d.len())?;
        Ok(Self {
            policy,
            state: Some(State::Detect {
                private_key,
                pad_b,
                pad_d,
            }),
        })
    }

    /// Consumes available handshake fields and appends any response to `out`.
    ///
    /// `lookup` maps an unmasked [`super::skey_digest`] to the corresponding wire info hash.
    /// `Ok(None)` requests more input. Append it to the remaining bytes in `input`.
    /// A plaintext result leaves `input` intact for the normal BitTorrent parser. An MSE
    /// result takes any trailing stream bytes from `input` into the outcome. Final results
    /// and errors are terminal for this connection's handshake.
    pub fn feed(
        &mut self,
        input: &mut BytesMut,
        out: &mut BytesMut,
        mut lookup: impl FnMut(Id20) -> Option<Id20>,
    ) -> Result<Option<ResponderOutcome>, MseError> {
        let mut state = self.state.take().ok_or(MseError::Finished)?;
        while input.len() >= state.field_len() {
            state = match state {
                State::Detect {
                    private_key,
                    pad_b,
                    pad_d,
                } => {
                    if input[0] as usize == PROTOCOL_STRING.len()
                        && &input[1..BT_PREFIX_LEN] == PROTOCOL_STRING
                    {
                        if !self.policy.accepts_direct_plaintext() {
                            return Err(MseError::PlaintextForbidden);
                        }
                        return Ok(Some(ResponderOutcome::Plaintext));
                    }
                    if self.policy.methods() == 0 {
                        return Err(MseError::Disabled);
                    }
                    State::PublicKey {
                        private_key,
                        pad_b,
                        pad_d,
                    }
                }
                State::PublicKey {
                    private_key,
                    pad_b,
                    pad_d,
                } => {
                    let peer_key = read_array(input);
                    let private_key = BigUint::from_bytes_be(&private_key);
                    let secret = shared_secret(&private_key, &peer_key)?;
                    out.reserve(PUBLIC_KEY_LEN + pad_b.len());
                    out.put_slice(&public_key(&private_key));
                    out.put_slice(&pad_b);
                    State::Sync {
                        secret,
                        marker: req1(&secret),
                        skipped: 0,
                        pad_d,
                    }
                }
                State::Sync {
                    secret,
                    marker,
                    mut skipped,
                    pad_d,
                } => {
                    if find_sync(input, &marker, &mut skipped)? {
                        State::InfoHash { secret, pad_d }
                    } else {
                        State::Sync {
                            secret,
                            marker,
                            skipped,
                            pad_d,
                        }
                    }
                }
                State::InfoHash { secret, pad_d } => {
                    let digest = xor_req3(Id20(read_array(input)), &secret);
                    let info_hash = lookup(digest).ok_or(MseError::UnknownInfoHash)?;
                    State::Header {
                        cipher: Rc4Pair::for_responder(&secret, info_hash),
                        info_hash,
                        pad_d,
                    }
                }
                State::Header {
                    mut cipher,
                    info_hash,
                    pad_d,
                } => {
                    cipher
                        .decrypt
                        .apply(&mut input[..VC.len() + METHOD_AND_LEN]);
                    if read_array::<{ VC.len() }>(input) != VC {
                        return Err(MseError::InvalidSync);
                    }
                    let (offered, len) = read_method_and_len(input)?;
                    let method = self.policy.select_method(offered)?;
                    State::Padding {
                        reply: Reply {
                            cipher,
                            info_hash,
                            method,
                            pad_d,
                        },
                        len,
                    }
                }
                State::Padding { mut reply, len } => {
                    reply.cipher.decrypt.apply(&mut input[..len + 2]);
                    input.advance(len);
                    let len = usize::from(input.get_u16());
                    check_ia(len)?;
                    State::InitialPayload { reply, len }
                }
                State::InitialPayload { reply, len } => {
                    let Reply {
                        mut cipher,
                        info_hash,
                        method,
                        pad_d,
                    } = reply;
                    cipher.decrypt.apply(&mut input[..len]);
                    let ia = input.split_to(len).freeze();

                    out.reserve(VC.len() + METHOD_AND_LEN + pad_d.len());
                    let start = out.len();
                    write_header(out, method, &pad_d);
                    cipher.encrypt.apply(&mut out[start..]);
                    return Ok(Some(ResponderOutcome::Mse(finish(
                        cipher, method, info_hash, ia, input,
                    ))));
                }
            };
        }
        self.state = Some(state);
        Ok(None)
    }
}
