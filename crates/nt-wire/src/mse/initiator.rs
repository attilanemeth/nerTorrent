use std::fmt;

use bytes::{Buf, BufMut, Bytes, BytesMut};
use nt_core::Id20;
use num_bigint::BigUint;

use super::crypto::{check_private_key, public_key, req1, shared_secret, skey_digest, xor_req3};
use super::{
    HandshakePolicy, METHOD_AND_LEN, MseError, MseOutcome, PLAINTEXT, PUBLIC_KEY_LEN, Policy, RC4,
    Rc4Pair, VC, check_ia, check_padding, find_sync, finish, read_array, read_method_and_len,
    write_header,
};

/// The outgoing side of an MSE handshake. The caller already knows the wire info hash.
pub struct Initiator {
    policy: HandshakePolicy,
    info_hash: Id20,
    state: Option<State>,
}

enum State {
    PublicKey {
        private_key: BigUint,
        pad_c: Bytes,
        ia: Bytes,
    },
    Sync {
        cipher: Rc4Pair,
        marker: [u8; VC.len()],
        skipped: usize,
    },
    Header(Rc4Pair),
    Padding {
        cipher: Rc4Pair,
        method: u32,
        len: usize,
    },
}

impl State {
    fn field_len(&self) -> usize {
        match self {
            Self::PublicKey { .. } => PUBLIC_KEY_LEN,
            Self::Sync { .. } => VC.len(),
            Self::Header(_) => METHOD_AND_LEN,
            Self::Padding { len, .. } => *len,
        }
    }
}

impl fmt::Debug for Initiator {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Initiator")
            .field("policy", &self.policy)
            .finish_non_exhaustive()
    }
}

impl Initiator {
    /// Appends the first message, Ya and PadA, and returns the handshake state.
    ///
    /// Supply a fresh 160-bit private exponent and arbitrary padding up to 512 bytes each.
    /// `ia` is the optional initial BitTorrent handshake or its leading bytes.
    /// With [`Policy::Disabled`], send a regular BitTorrent handshake instead.
    pub fn start(
        policy: Policy,
        private_key: [u8; 20],
        info_hash: Id20,
        pad_a: &[u8],
        pad_c: Bytes,
        ia: Bytes,
        out: &mut BytesMut,
    ) -> Result<Self, MseError> {
        Self::start_with_policy(
            HandshakePolicy::Standard(policy),
            private_key,
            info_hash,
            pad_a,
            pad_c,
            ia,
            out,
        )
    }

    /// Starts MSE and offers only plaintext for the subsequent BitTorrent stream.
    ///
    /// The negotiation and initial payload still use the MSE handshake cipher.
    /// The private key, padding and initial payload follow the rules of [`Self::start`].
    pub fn start_plaintext_stream(
        private_key: [u8; 20],
        info_hash: Id20,
        pad_a: &[u8],
        pad_c: Bytes,
        ia: Bytes,
        out: &mut BytesMut,
    ) -> Result<Self, MseError> {
        Self::start_with_policy(
            HandshakePolicy::PlaintextStreamOnly,
            private_key,
            info_hash,
            pad_a,
            pad_c,
            ia,
            out,
        )
    }

    fn start_with_policy(
        policy: HandshakePolicy,
        private_key: [u8; 20],
        info_hash: Id20,
        pad_a: &[u8],
        pad_c: Bytes,
        ia: Bytes,
        out: &mut BytesMut,
    ) -> Result<Self, MseError> {
        if policy.methods() == 0 {
            return Err(MseError::Disabled);
        }
        check_private_key(&private_key)?;
        check_padding(pad_a.len())?;
        check_padding(pad_c.len())?;
        check_ia(ia.len())?;
        let private_key = BigUint::from_bytes_be(&private_key);
        out.reserve(PUBLIC_KEY_LEN + pad_a.len());
        out.put_slice(&public_key(&private_key));
        out.put_slice(pad_a);
        Ok(Self {
            policy,
            info_hash,
            state: Some(State::PublicKey {
                private_key,
                pad_c,
                ia,
            }),
        })
    }

    /// Consumes available handshake fields and appends any response to `out`.
    ///
    /// `Ok(None)` requests more input. Append it to the remaining bytes in `input`.
    /// `Ok(Some(_))` takes any trailing stream bytes from `input` into the outcome.
    /// Completion and errors are terminal for this connection's handshake.
    pub fn feed(
        &mut self,
        input: &mut BytesMut,
        out: &mut BytesMut,
    ) -> Result<Option<MseOutcome>, MseError> {
        let mut state = self.state.take().ok_or(MseError::Finished)?;
        while input.len() >= state.field_len() {
            state = match state {
                State::PublicKey {
                    private_key,
                    pad_c,
                    ia,
                } => {
                    let peer_key = read_array(input);
                    let secret = shared_secret(&private_key, &peer_key)?;
                    let mut cipher = Rc4Pair::for_initiator(&secret, self.info_hash);
                    let skey = xor_req3(skey_digest(self.info_hash), &secret);
                    out.reserve(
                        2 * Id20::LEN + VC.len() + METHOD_AND_LEN + pad_c.len() + 2 + ia.len(),
                    );
                    out.put_slice(&req1(&secret));
                    out.put_slice(skey.as_ref());
                    let start = out.len();
                    write_header(out, self.policy.methods(), &pad_c);
                    out.put_u16(ia.len() as u16);
                    out.put_slice(&ia);
                    cipher.encrypt.apply(&mut out[start..]);

                    let mut marker = VC;
                    cipher.decrypt.apply(&mut marker);
                    State::Sync {
                        cipher,
                        marker,
                        skipped: 0,
                    }
                }
                State::Sync {
                    cipher,
                    marker,
                    mut skipped,
                } => {
                    if find_sync(input, &marker, &mut skipped)? {
                        State::Header(cipher)
                    } else {
                        State::Sync {
                            cipher,
                            marker,
                            skipped,
                        }
                    }
                }
                State::Header(mut cipher) => {
                    cipher.decrypt.apply(&mut input[..METHOD_AND_LEN]);
                    let (method, len) = read_method_and_len(input)?;
                    if !matches!(method, PLAINTEXT | RC4) || method & self.policy.methods() == 0 {
                        return Err(MseError::UnsupportedMethod(method));
                    }
                    State::Padding {
                        cipher,
                        method,
                        len,
                    }
                }
                State::Padding {
                    mut cipher,
                    method,
                    len,
                } => {
                    cipher.decrypt.apply(&mut input[..len]);
                    input.advance(len);
                    return Ok(Some(finish(
                        cipher,
                        method,
                        self.info_hash,
                        Bytes::new(),
                        input,
                    )));
                }
            };
        }
        self.state = Some(state);
        Ok(None)
    }
}
