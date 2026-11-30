//! MSE/PE in the session: the stream cipher the peer loop applies in place, and the
//! handshake drivers for both directions around the sans-IO `nt_wire::mse` state machines.
//!
//! The state machines bound what they buffer: at most 513 unconsumed bytes pend between
//! reads, and padding or the synchronisation search beyond 512 bytes is an error. Callers
//! bound the wall-clock time with `handshake_timeout` and the outgoing `mse_key_timeout`.

use crate::config::{EncryptionPolicy, SessionConfig};
use crate::transport::Transport;
use bytes::{Bytes, BytesMut};
use nt_core::Id20;
use nt_wire::Handshake;
use nt_wire::mse::{
    Cipher, Initiator, MAX_PADDING_LEN, Policy, Rc4Pair, Responder, ResponderOutcome,
};
use std::sync::Arc;
use tokio::sync::Semaphore;
use tokio::time::timeout;

const PLAINTEXT_PREFIX: &[u8; 20] = b"\x13BitTorrent protocol";

/// Whether the bytes so far are the start of a plaintext BitTorrent handshake (the length 19
/// and the protocol string), as far as they go. Such input costs the responder nothing, so it
/// is not worth a trip to the blocking pool; anything else may start a Diffie-Hellman step.
fn looks_plaintext(buf: &[u8]) -> bool {
    !buf.is_empty() && PLAINTEXT_PREFIX.starts_with(&buf[..buf.len().min(PLAINTEXT_PREFIX.len())])
}

/// Encoded length of the peer's MSE Diffie-Hellman key.
const DH_KEY_LEN: usize = 96;

/// One direction of the stream: RC4 or nothing. An enum, not a trait object, so the plaintext
/// path costs one predictable branch per read or write.
#[derive(Debug)]
#[allow(
    clippy::large_enum_variant,
    reason = "Inline RC4 state; boxing would add a pointer chase per run of bytes"
)]
pub(crate) enum Crypt {
    Plain,
    Rc4(Cipher),
}

impl Crypt {
    #[inline]
    pub(crate) fn apply(&mut self, data: &mut [u8]) {
        if let Self::Rc4(c) = self {
            c.apply(data);
        }
    }
}

/// Both directions of a connection.
#[derive(Debug)]
pub(crate) struct Crypto {
    pub(crate) enc: Crypt,
    pub(crate) dec: Crypt,
}

impl Crypto {
    pub(crate) const fn plain() -> Self {
        Self {
            enc: Crypt::Plain,
            dec: Crypt::Plain,
        }
    }

    pub(crate) fn from_pair(pair: Option<Rc4Pair>) -> Self {
        match pair {
            Some(p) => Self {
                enc: Crypt::Rc4(p.encrypt),
                dec: Crypt::Rc4(p.decrypt),
            },
            None => Self::plain(),
        }
    }

    pub(crate) fn is_encrypted(&self) -> bool {
        matches!(self.enc, Crypt::Rc4(_))
    }
}

/// Maps the session policy to the wire module's (`Disabled` never starts MSE). `Enabled` is
/// the obfuscated handshake with a plaintext payload whenever the peer accepts it (libtorrent's
/// `prefer_rc4 = false`); `Required` is RC4 only.
const fn wire_policy(p: EncryptionPolicy) -> Policy {
    match p {
        EncryptionPolicy::Disabled => Policy::Disabled,
        EncryptionPolicy::Enabled => Policy::PreferPlaintext,
        EncryptionPolicy::Required => Policy::Forced,
    }
}

fn private_key() -> [u8; 20] {
    loop {
        let k: [u8; 20] = rand::random();
        if k.iter().any(|b| *b != 0) {
            return k;
        }
    }
}

fn padding() -> Bytes {
    let len = usize::from(rand::random::<u16>()) % (MAX_PADDING_LEN + 1);
    let mut v = vec![0u8; len];
    rand::fill(&mut v[..]);
    Bytes::from(v)
}

/// Reads until a complete BitTorrent handshake is in `buf`, decrypting what arrives.
/// `buf` keeps the bytes after the handshake (already decrypted).
pub(crate) async fn read_handshake_with(
    stream: &mut Transport,
    buf: &mut BytesMut,
    dec: &mut Crypt,
) -> Option<Handshake> {
    loop {
        match Handshake::decode(buf) {
            Ok(Some(hs)) => return Some(hs),
            Ok(None) => {}
            Err(_) => return None,
        }
        let before = buf.len();
        match stream.read_buf(buf).await {
            Ok(0) | Err(_) => return None,
            Ok(_) => dec.apply(&mut buf[before..]),
        }
    }
}

/// Runs one CPU-bound step of an MSE handshake (the Diffie-Hellman modular exponentiations)
/// off the async worker threads, after taking one of the session's few MSE permits. `None`:
/// the permit pool is closed or the blocking task failed; drop the connection.
async fn offload<T: Send + 'static>(
    limit: &Arc<Semaphore>,
    f: impl FnOnce() -> T + Send + 'static,
) -> Option<T> {
    let permit = Arc::clone(limit).acquire_owned().await.ok()?;
    tokio::task::spawn_blocking(move || {
        // Cancelling the handshake does not stop a running blocking computation.
        let _permit = permit;
        f()
    })
    .await
    .ok()
}

/// Maps an unmasked SKEY digest to a registered info hash (see [`accept`]).
pub(crate) type SkeyLookup = Arc<dyn Fn(Id20) -> Option<Id20> + Send + Sync>;

/// A finished handshake, either direction.
pub(crate) struct Done {
    pub(crate) remote: Handshake,
    pub(crate) buf: BytesMut,
    pub(crate) crypto: Crypto,
}

#[derive(Debug)]
pub(crate) enum MseFailure {
    MissingKey,
    KeyTimeout,
    HandshakeFailed,
    HandshakeTimeout,
}

/// Runs the MSE handshake on a fresh connection, then the BitTorrent handshake inside the
/// negotiated stream (ours travels as the initial payload).
pub(crate) async fn connect_mse(
    stream: &mut Transport,
    cfg: &SessionConfig,
    ours: &Handshake,
    mse: &Arc<Semaphore>,
) -> Result<Done, MseFailure> {
    let mut inbuf = BytesMut::with_capacity(1024);
    let (mut init, mut out) = timeout(cfg.mse_key_timeout, async {
        let wire = wire_policy(cfg.encryption);
        let (key, pad_a, pad_c) = (private_key(), padding(), padding());
        let info_hash = ours.info_hash;
        let ia = Bytes::copy_from_slice(&ours.to_bytes());
        let (init, mut out) = offload(mse, move || {
            let mut out = BytesMut::with_capacity(1024);
            let init = Initiator::start(wire, key, info_hash, &pad_a, pad_c, ia, &mut out);
            (init, out)
        })
        .await?;
        let init = init.ok()?;
        stream.write_all(&out).await.ok()?;
        out.clear();
        while inbuf.len() < DH_KEY_LEN {
            if stream.read_buf(&mut inbuf).await.ok()? == 0 {
                return None;
            }
            // A peer that answers MSE with a plaintext BitTorrent handshake is not an MSE
            // peer: stop at once and let the caller retry in plaintext. Only the whole
            // 20-byte prefix (0x13 + "BitTorrent protocol") counts, so fewer bytes never
            // misfire. Yb is a random 96-byte DH value, so a real MSE reply starts with
            // these 20 bytes with probability exactly 2^-160. Once 96 bytes have arrived
            // without a match the peer has sent its key and stays on the MSE path.
            if inbuf.starts_with(PLAINTEXT_PREFIX) {
                return None;
            }
        }
        Some((init, out))
    })
    .await
    .map_err(|_| MseFailure::KeyTimeout)?
    .ok_or(MseFailure::MissingKey)?;

    timeout(cfg.handshake_timeout, async {
        let outcome = loop {
            let (r, back, i, o) = offload(mse, move || {
                let r = init.feed(&mut inbuf, &mut out);
                (r, init, inbuf, out)
            })
            .await?;
            (init, inbuf, out) = (back, i, o);
            if let Some(o) = r.ok()? {
                break o;
            }
            if !out.is_empty() {
                stream.write_all(&out).await.ok()?;
                out.clear();
            }
            if stream.read_buf(&mut inbuf).await.ok()? == 0 {
                return None;
            }
        };
        let mut buf = BytesMut::from(&outcome.leftover_plaintext[..]);
        let mut crypto = Crypto::from_pair(outcome.cipher);
        let remote = read_handshake_with(stream, &mut buf, &mut crypto.dec).await?;
        Some(Done {
            remote,
            buf,
            crypto,
        })
    })
    .await
    .map_err(|_| MseFailure::HandshakeTimeout)?
    .ok_or(MseFailure::HandshakeFailed)
}

/// Detects plaintext or MSE on a fresh incoming connection and reads the peer's BitTorrent
/// handshake. `lookup` maps an unmasked SKEY digest to a registered info hash (it must not
/// block or hold a lock across an await). An MSE handshake's modular exponentiations run on
/// the blocking pool, `mse` permits at a time. `None` means: drop the connection.
pub(crate) async fn accept(
    stream: &mut Transport,
    policy: EncryptionPolicy,
    mse: &Arc<Semaphore>,
    lookup: &SkeyLookup,
) -> Option<Done> {
    let mut resp = Responder::new(wire_policy(policy), private_key(), padding(), padding()).ok()?;
    let mut inbuf = BytesMut::with_capacity(1024);
    let mut out = BytesMut::with_capacity(1024);
    let outcome = loop {
        let n = stream.read_buf(&mut inbuf).await.ok()?;
        if n == 0 {
            return None;
        }
        let r = if looks_plaintext(&inbuf) {
            // A plaintext handshake: nothing to compute.
            resp.feed(&mut inbuf, &mut out, |d| lookup(d)).ok()?
        } else {
            let lookup = Arc::clone(lookup);
            let (r, back, i, o) = offload(mse, move || {
                let r = resp.feed(&mut inbuf, &mut out, |d| lookup(d));
                (r, resp, inbuf, out)
            })
            .await?;
            (resp, inbuf, out) = (back, i, o);
            r.ok()?
        };
        if !out.is_empty() {
            stream.write_all(&out).await.ok()?;
            out.clear();
        }
        if let Some(o) = r {
            break o;
        }
    };
    match outcome {
        ResponderOutcome::Plaintext => {
            let mut crypto = Crypto::plain();
            let remote = read_handshake_with(stream, &mut inbuf, &mut crypto.dec).await?;
            Some(Done {
                remote,
                buf: inbuf,
                crypto,
            })
        }
        ResponderOutcome::Mse(o) => {
            let mut buf = BytesMut::with_capacity(4096);
            buf.extend_from_slice(&o.ia);
            buf.extend_from_slice(&o.leftover_plaintext);
            let mut crypto = Crypto::from_pair(o.cipher);
            let remote = read_handshake_with(stream, &mut buf, &mut crypto.dec).await?;
            (remote.info_hash == o.info_hash).then_some(Done {
                remote,
                buf,
                crypto,
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::future::{Future, poll_fn};
    use std::sync::mpsc;
    use std::task::Poll;
    use std::time::Duration;
    use tokio::sync::oneshot;

    #[tokio::test]
    async fn cancelled_handshakes_hold_slots_until_blocking_work_finishes() {
        const CONCURRENCY: usize = 2;
        let limit = Arc::new(Semaphore::new(CONCURRENCY));
        let mut handshakes = Vec::new();
        let mut releases = Vec::new();
        for _ in 0..CONCURRENCY {
            let (started, entered) = oneshot::channel();
            let (release, wait) = mpsc::channel::<()>();
            let worker_limit = Arc::clone(&limit);
            handshakes.push(tokio::spawn(async move {
                offload(&worker_limit, move || {
                    let _ = started.send(());
                    let _ = wait.recv_timeout(Duration::from_secs(10));
                })
                .await
            }));
            releases.push(release);
            timeout(Duration::from_secs(5), entered)
                .await
                .unwrap()
                .unwrap();
        }
        for handshake in handshakes {
            handshake.abort();
            assert!(handshake.await.unwrap_err().is_cancelled());
        }

        let mut next = std::pin::pin!(offload(&limit, || 42));
        assert!(poll_fn(|cx| Poll::Ready(next.as_mut().poll(cx).is_pending())).await);
        // A poll under the old implementation acquires an available slot and schedules
        // another computation. Check the permits before polling any further waiter.
        assert_eq!(limit.available_permits(), 0);
        drop(releases.pop());
        assert_eq!(
            timeout(Duration::from_secs(5), next).await.unwrap(),
            Some(42)
        );
    }
}
