use std::io;

use nt_core::BLOCK_SIZE;
use nt_wire::{Decoder, PIECE_HEADER_LEN, msg_id};

const MAX_LOWAT: usize = BLOCK_SIZE as usize + PIECE_HEADER_LEN;

/// The loop has already drained complete frames and rejected invalid lengths.
pub(super) fn piece_recv_lowat(decoder: &Decoder, buf: &[u8]) -> u32 {
    if buf.len() < PIECE_HEADER_LEN || buf[4] != msg_id::PIECE {
        return 1;
    }
    decoder.bytes_needed(buf).clamp(1, MAX_LOWAT) as u32
}

pub(super) struct RecvLowat {
    current: u32,
    enabled: bool,
    suspended: bool,
    #[cfg(test)]
    setter: Option<Box<dyn FnMut(u32) -> io::Result<()> + Send>>,
}

impl RecvLowat {
    pub(super) const fn new(enabled: bool) -> Self {
        Self {
            current: 1,
            enabled,
            suspended: false,
            #[cfg(test)]
            setter: None,
        }
    }

    pub(super) const fn should_batch(&self) -> bool {
        self.enabled && !self.suspended
    }

    pub(super) const fn is_raised(&self) -> bool {
        self.current > 1
    }

    pub(super) const fn is_suspended(&self) -> bool {
        self.suspended
    }

    pub(super) fn suspend_until_read(&mut self) {
        self.suspended = true;
    }

    pub(super) fn on_read(&mut self) {
        self.suspended = false;
    }

    #[cfg(test)]
    pub(super) fn with_setter(setter: impl FnMut(u32) -> io::Result<()> + Send + 'static) -> Self {
        Self {
            setter: Some(Box::new(setter)),
            ..Self::new(true)
        }
    }

    pub(super) fn update(
        &mut self,
        want: u32,
        mut set: impl FnMut(u32) -> io::Result<()>,
    ) -> io::Result<()> {
        if !self.enabled || self.current == want {
            return Ok(());
        }
        #[cfg(test)]
        let mut set = |bytes| match &mut self.setter {
            Some(setter) => setter(bytes),
            None => set(bytes),
        };

        if let Err(error) = set(want) {
            self.enabled = false;
            if self.current != 1 {
                // A failed setter leaves the previous threshold in place. If recovery fails,
                // the peer must close rather than keep reading with that threshold.
                set(1)?;
                self.current = 1;
            }
            tracing::debug!(%error, "disabled TCP receive low-water batching for peer");
            return Ok(());
        }
        self.current = want;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn header(id: u8, len: u32) -> [u8; PIECE_HEADER_LEN] {
        let mut buf = [0; PIECE_HEADER_LEN];
        buf[..4].copy_from_slice(&len.to_be_bytes());
        buf[4] = id;
        buf
    }

    #[test]
    fn no_frame_or_partial_header_uses_one_byte() {
        let decoder = Decoder::new();
        let frame = header(msg_id::PIECE, BLOCK_SIZE + 9);
        for n in 0..PIECE_HEADER_LEN {
            assert_eq!(piece_recv_lowat(&decoder, &frame[..n]), 1, "{n}");
        }
    }

    #[test]
    fn partial_piece_uses_actual_missing_bytes() {
        let decoder = Decoder::new();
        for block_len in [BLOCK_SIZE, 137] {
            let mut buf = header(msg_id::PIECE, block_len + 9).to_vec();
            buf.extend_from_slice(&[0; 31]);
            assert_eq!(piece_recv_lowat(&decoder, &buf), block_len - 31);

            buf.resize(PIECE_HEADER_LEN + block_len as usize - 1, 0);
            assert_eq!(piece_recv_lowat(&decoder, &buf), 1);
            buf.push(0);
            assert_eq!(piece_recv_lowat(&decoder, &buf), 1);
        }
    }

    #[test]
    fn threshold_is_capped_even_for_an_oversized_length() {
        // The live decoder rejects this frame before another read. Exercise the cap
        // independently of the decoder's current 16 KiB block limit.
        let buf = header(msg_id::PIECE, u32::MAX);
        assert_eq!(piece_recv_lowat(&Decoder::new(), &buf), MAX_LOWAT as u32);
    }

    #[test]
    fn only_piece_frames_are_batched() {
        let decoder = Decoder::new();
        for (id, len) in [
            (msg_id::BITFIELD, 32 * 1024),
            (msg_id::EXTENDED, 32 * 1024),
            (msg_id::CHOKE, 1),
            (msg_id::REJECT_REQUEST, 13),
        ] {
            let buf = header(id, len);
            assert_eq!(piece_recv_lowat(&decoder, &buf), 1);
        }
    }

    #[test]
    fn setter_runs_only_when_enabled_and_threshold_changes() -> io::Result<()> {
        let mut calls = Vec::new();
        let mut set = |want| {
            calls.push(want);
            Ok(())
        };
        RecvLowat::new(false).update(42, &mut set)?;
        let mut lowat = RecvLowat::new(true);
        for want in [1, 42, 42, 1, 1] {
            lowat.update(want, &mut set)?;
        }
        assert_eq!(calls, [42, 1]);
        Ok(())
    }

    #[test]
    fn failure_at_one_disables_batching_without_a_restore() -> io::Result<()> {
        let mut lowat = RecvLowat::new(true);
        let mut calls = Vec::new();
        let mut set = |want| {
            calls.push(want);
            Err(io::Error::from(io::ErrorKind::PermissionDenied))
        };
        lowat.update(42, &mut set)?;
        assert!(!lowat.should_batch());
        assert_eq!(lowat.current, 1);
        lowat.update(21, &mut set)?;
        assert_eq!(calls, [42]);
        Ok(())
    }

    #[test]
    fn failure_when_raised_can_restore_one_and_disable_batching() -> io::Result<()> {
        let mut lowat = RecvLowat::new(true);
        let mut calls = Vec::new();
        let mut set = |want| {
            calls.push(want);
            if want == 21 {
                Err(io::Error::from(io::ErrorKind::PermissionDenied))
            } else {
                Ok(())
            }
        };
        lowat.update(42, &mut set)?;
        lowat.update(21, &mut set)?;
        assert!(!lowat.should_batch());
        assert_eq!(lowat.current, 1);
        lowat.update(10, &mut set)?;
        assert_eq!(calls, [42, 21, 1]);
        Ok(())
    }

    #[test]
    fn failed_restore_when_raised_is_fatal() -> io::Result<()> {
        let mut lowat = RecvLowat::new(true);
        let mut calls = Vec::new();
        let mut set = |want| {
            calls.push(want);
            if want == 42 {
                Ok(())
            } else {
                Err(io::Error::from(io::ErrorKind::PermissionDenied))
            }
        };
        lowat.update(42, &mut set)?;
        assert_eq!(
            lowat
                .update(21, &mut set)
                .expect_err("failed restore")
                .kind(),
            io::ErrorKind::PermissionDenied
        );
        assert_eq!(calls, [42, 21, 1]);
        assert_eq!(lowat.current, 42);
        Ok(())
    }
}
