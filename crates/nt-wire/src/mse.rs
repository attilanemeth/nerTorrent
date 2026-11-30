//! BitTorrent Message Stream Encryption / Protocol Encryption (MSE/PE).
//!
//! Start an outgoing handshake with [`Initiator::start`] or accept an incoming connection
//! with [`Responder::new`]. Append each read to the same [`BytesMut`] and pass it to
//! [`Initiator::feed`] or [`Responder::feed`]. Send the bytes each call appends to the output
//! buffer in order. The state machines consume completed fields directly from the caller's
//! buffer. A pending call leaves at most 513 unconsumed bytes (PadC plus a partial IA length).
//!
//! On MSE completion, process the incoming initial payload, if present, before the decrypted
//! bytes that followed the handshake in the same read. Continue applying the negotiated cipher
//! in place before decoding incoming wire data or after encoding outgoing wire data.
//! The caller's read-buffer budget bounds the trailing stream bytes decrypted on completion.
//! Use [`Initiator::start_plaintext_stream`] and [`Responder::new_plaintext_stream`] to require
//! an MSE handshake with plaintext as the only permitted stream method.
//!
//! This legacy protocol provides obfuscation. The caller supplies fresh private-key bytes and
//! all padding. Empty or zero-filled padding is supported, as are arbitrary peer padding bytes.

use std::fmt;

use bytes::{Buf, BufMut, Bytes, BytesMut};
use nt_core::Id20;

use crate::Handshake;

mod crypto;
mod initiator;
mod responder;

pub use crypto::{Cipher, Rc4Pair, skey_digest};
pub use initiator::Initiator;
pub use responder::{Responder, ResponderOutcome};

/// Maximum size of each of PadA, PadB, PadC and PadD.
pub const MAX_PADDING_LEN: usize = 512;

/// Maximum initial payload for BitTorrent peers, matching libtorrent's BEP 3 handshake limit.
pub const MAX_INITIAL_PAYLOAD_LEN: usize = Handshake::LEN;

const PUBLIC_KEY_LEN: usize = 96;
const VC: [u8; 8] = [0; 8];
const METHOD_AND_LEN: usize = 4 + 2;
const PLAINTEXT: u32 = 0x01;
const RC4: u32 = 0x02;
const BOTH_METHODS: u32 = RC4 | PLAINTEXT;

/// Local policy for MSE and the underlying BitTorrent stream.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Policy {
    /// Accept only a direct plaintext BitTorrent handshake. Skip MSE on outgoing connections.
    Disabled,
    /// Offer both stream methods, prefer RC4 when responding, and accept direct plaintext.
    Enabled,
    /// Require MSE with RC4 for the stream.
    Forced,
    /// Offer both stream methods and accept either selection when initiating. When responding,
    /// prefer plaintext and also accept direct plaintext BitTorrent handshakes.
    ///
    /// An MSE handshake still obfuscates the negotiation and initial payload. The session
    /// will map its default encryption policy to this variant.
    PreferPlaintext,
}

#[derive(Clone, Copy)]
enum HandshakePolicy {
    Standard(Policy),
    PlaintextStreamOnly,
}

impl HandshakePolicy {
    const fn methods(self) -> u32 {
        match self {
            Self::Standard(Policy::Disabled) => 0,
            Self::Standard(Policy::Enabled | Policy::PreferPlaintext) => BOTH_METHODS,
            Self::Standard(Policy::Forced) => RC4,
            Self::PlaintextStreamOnly => PLAINTEXT,
        }
    }

    const fn accepts_direct_plaintext(self) -> bool {
        matches!(
            self,
            Self::Standard(Policy::Disabled | Policy::Enabled | Policy::PreferPlaintext)
        )
    }

    const fn select_method(self, offered: u32) -> Result<u32, MseError> {
        match offered & self.methods() {
            BOTH_METHODS if matches!(self, Self::Standard(Policy::PreferPlaintext)) => {
                Ok(PLAINTEXT)
            }
            RC4 | BOTH_METHODS => Ok(RC4),
            PLAINTEXT => Ok(PLAINTEXT),
            _ => Err(MseError::UnsupportedMethod(offered)),
        }
    }
}

impl fmt::Debug for HandshakePolicy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Standard(policy) => policy.fmt(f),
            Self::PlaintextStreamOnly => f.write_str("PlaintextStreamOnly"),
        }
    }
}

/// A completed MSE handshake.
#[derive(Debug)]
pub struct MseOutcome {
    /// Directional stream state after the handshake, or `None` for negotiated plaintext.
    pub cipher: Option<Rc4Pair>,
    /// The 20-byte BitTorrent wire info hash used as SKEY.
    pub info_hash: Id20,
    /// Already-decrypted peer stream bytes from the final input buffer, after the IA.
    pub leftover_plaintext: Bytes,
    /// Decrypted initial payload received by the responder. Empty for the initiator.
    pub ia: Bytes,
}

/// An unrecoverable MSE handshake error.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum MseError {
    /// The local policy disables MSE.
    #[error("MSE is disabled")]
    Disabled,
    /// The local policy requires MSE and the peer sent a plaintext BitTorrent handshake.
    #[error("plaintext BitTorrent handshake is forbidden by MSE policy")]
    PlaintextForbidden,
    /// The caller supplied a zero Diffie–Hellman private exponent.
    #[error("MSE private key is zero")]
    InvalidPrivateKey,
    /// The peer sent a Diffie–Hellman public key outside the allowed range.
    #[error("invalid MSE public key")]
    InvalidPublicKey,
    /// The verification constant or sync hash is incorrect or outside the padding window.
    #[error("invalid MSE verification or synchronization marker")]
    InvalidSync,
    /// No local info hash matches the peer's obfuscated SKEY.
    #[error("unknown MSE info hash")]
    UnknownInfoHash,
    /// The peer advertised no compatible method or sent an invalid selection.
    #[error("unsupported MSE crypto method field {0:#010x}")]
    UnsupportedMethod(u32),
    /// A padding length exceeds the protocol limit.
    #[error("MSE padding length {0} exceeds {MAX_PADDING_LEN} bytes")]
    PaddingTooLong(usize),
    /// The initial payload exceeds the BitTorrent handshake limit.
    #[error("MSE initial payload length {0} exceeds {MAX_INITIAL_PAYLOAD_LEN} bytes")]
    InitialPayloadTooLong(usize),
    /// `feed` was called after a final result or error.
    #[error("MSE handshake has already finished")]
    Finished,
}

fn check_padding(len: usize) -> Result<(), MseError> {
    if len > MAX_PADDING_LEN {
        return Err(MseError::PaddingTooLong(len));
    }
    Ok(())
}

fn check_ia(len: usize) -> Result<(), MseError> {
    if len > MAX_INITIAL_PAYLOAD_LEN {
        return Err(MseError::InitialPayloadTooLong(len));
    }
    Ok(())
}

fn write_header(out: &mut BytesMut, methods: u32, padding: &[u8]) {
    out.put_slice(&VC);
    out.put_u32(methods);
    out.put_u16(padding.len() as u16);
    out.put_slice(padding);
}

fn read_method_and_len(input: &mut BytesMut) -> Result<(u32, usize), MseError> {
    let method = input.get_u32();
    let pad_len = usize::from(input.get_u16());
    check_padding(pad_len)?;
    Ok((method, pad_len))
}

fn read_array<const N: usize>(input: &mut BytesMut) -> [u8; N] {
    let mut bytes = [0; N];
    input.copy_to_slice(&mut bytes);
    bytes
}

// Each call consumes all tested start positions, retaining only a possible partial marker.
// The last admissible start position is exactly MAX_PADDING_LEN bytes after the public key.
fn find_sync(input: &mut BytesMut, marker: &[u8], skipped: &mut usize) -> Result<bool, MseError> {
    let windows = input.windows(marker.len());
    let attempts = windows.len().min(MAX_PADDING_LEN + 1 - *skipped);
    if let Some(offset) = windows.take(attempts).position(|w| w == marker) {
        input.advance(offset + marker.len());
        return Ok(true);
    }
    input.advance(attempts);
    *skipped += attempts;
    if *skipped > MAX_PADDING_LEN {
        return Err(MseError::InvalidSync);
    }
    Ok(false)
}

fn finish(
    mut cipher: Rc4Pair,
    method: u32,
    info_hash: Id20,
    ia: Bytes,
    input: &mut BytesMut,
) -> MseOutcome {
    let cipher = if method == RC4 {
        cipher.decrypt.apply(input);
        Some(cipher)
    } else {
        None
    };
    MseOutcome {
        cipher,
        info_hash,
        leftover_plaintext: input.split().freeze(),
        ia,
    }
}

#[cfg(test)]
mod tests;
