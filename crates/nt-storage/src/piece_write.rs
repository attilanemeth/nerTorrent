//! Borrowed block fragments for positional writes on a disk worker.
use std::fs::File;
use std::io;
#[cfg(unix)]
use std::io::IoSlice;
#[cfg(windows)]
use std::io::{BufWriter, Write};

use bytes::Bytes;

/// Traverses the job once, including virtual padding and file boundaries inside blocks.
pub(crate) struct BlockCursor<'a> {
    blocks: &'a [Bytes],
    current: &'a [u8],
}

impl<'a> BlockCursor<'a> {
    pub(crate) fn new(blocks: &'a [Bytes]) -> Self {
        Self {
            blocks,
            current: &[],
        }
    }

    /// Take one nonempty fragment of the next `remaining` bytes.
    pub(crate) fn take(&mut self, remaining: &mut usize) -> io::Result<&'a [u8]> {
        while self.current.is_empty() {
            let (block, rest) = self
                .blocks
                .split_first()
                .ok_or(io::ErrorKind::InvalidInput)?;
            self.current = block;
            self.blocks = rest;
        }
        let n = self.current.len().min(*remaining);
        let (data, rest) = self.current.split_at(n);
        self.current = rest;
        *remaining -= n;
        Ok(data)
    }

    pub(crate) fn skip(&mut self, mut len: usize) -> io::Result<()> {
        while len != 0 {
            self.take(&mut len)?;
        }
        Ok(())
    }
}

/// Counts actual syscall attempts and advances only by bytes the OS accepted.
pub(crate) struct PositionalWriter<'a> {
    pub(crate) file: &'a File,
    pub(crate) offset: u64,
    pub(crate) calls: u64,
}

impl PositionalWriter<'_> {
    #[cfg(unix)]
    pub(crate) fn write_slice(
        &mut self,
        blocks: &mut BlockCursor<'_>,
        mut len: usize,
    ) -> io::Result<()> {
        // Linux and macOS take up to 1024 iovecs. rustix also clamps to the target's
        // IOV_MAX, so a lower platform limit appears as an ordinary short write.
        const MAX_VECTORS: usize = 1024;
        if len == 0 {
            return Ok(());
        }
        // The usual 256 KiB piece needs only sixteen descriptors.
        let mut inline = [IoSlice::new(&[]); 16];
        for i in 0..inline.len() {
            inline[i] = IoSlice::new(blocks.take(&mut len)?);
            if len == 0 {
                return self.write_batch(&mut inline[..=i]);
            }
        }
        let mut buffers = Vec::with_capacity((inline.len() + blocks.blocks.len()).min(MAX_VECTORS));
        buffers.extend_from_slice(&inline);
        loop {
            while len != 0 && buffers.len() < MAX_VECTORS {
                buffers.push(IoSlice::new(blocks.take(&mut len)?));
            }
            self.write_batch(&mut buffers)?;
            if len == 0 {
                return Ok(());
            }
            buffers.clear();
        }
    }

    #[cfg(unix)]
    fn write_batch(&mut self, mut bufs: &mut [IoSlice<'_>]) -> io::Result<()> {
        let file = self.file;
        // rustix does not expose pwritev on every Unix target. Older Intel Macs
        // return ENOSYS from its weak-linked wrapper.
        #[cfg(not(any(
            target_os = "cygwin",
            target_os = "espidf",
            target_os = "haiku",
            target_os = "horizon",
            target_os = "nto",
            target_os = "redox",
            target_os = "solaris",
            target_os = "vita",
        )))]
        match self.write_all_at(&mut bufs, |bufs, offset| {
            rustix::io::pwritev(file, bufs, offset).map_err(io::Error::from)
        }) {
            Err(e) if e.raw_os_error() == Some(rustix::io::Errno::NOSYS.raw_os_error()) => {}
            result => return result,
        }
        self.write_all_at(&mut bufs, |bufs, offset| {
            std::os::unix::fs::FileExt::write_at(file, &bufs[0], offset)
        })
    }

    #[cfg(unix)]
    fn write_all_at(
        &mut self,
        bufs: &mut &mut [IoSlice<'_>],
        mut write: impl FnMut(&[IoSlice<'_>], u64) -> io::Result<usize>,
    ) -> io::Result<()> {
        while !bufs.is_empty() {
            self.calls += 1;
            match write(bufs, self.offset) {
                Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
                Ok(n) => {
                    self.offset += n as u64;
                    IoSlice::advance_slices(bufs, n);
                }
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }

    #[cfg(windows)]
    pub(crate) fn write_slice(
        &mut self,
        blocks: &mut BlockCursor<'_>,
        len: usize,
    ) -> io::Result<()> {
        let mut remaining = len;
        let first = blocks.take(&mut remaining)?;
        if remaining == 0 {
            return self.write_all(first);
        }
        let mut writer = BufWriter::with_capacity(len.min(crate::COALESCE_BYTES), self);
        let result = (|| {
            writer.write_all(first)?;
            while remaining != 0 {
                writer.write_all(blocks.take(&mut remaining)?)?;
            }
            writer.flush()
        })();
        // Drop without retrying a failed write.
        let _ = writer.into_parts();
        result
    }
}

#[cfg(windows)]
impl Write for PositionalWriter<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.calls += 1;
        let written = std::os::windows::fs::FileExt::seek_write(self.file, bytes, self.offset)?;
        self.offset += written as u64;
        Ok(written)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    #[test]
    fn interrupted_and_short_writes_resume_at_the_first_unwritten_byte() {
        let file = tempfile::tempfile().unwrap();
        let mut writer = PositionalWriter {
            file: &file,
            offset: 11,
            calls: 0,
        };
        let mut buffers = [
            IoSlice::new(b"abc"),
            IoSlice::new(b"defg"),
            IoSlice::new(b"hi"),
        ];
        // Stop inside the first vector, cross into the second, then land on a boundary.
        let mut returns = [Ok(2), Err(io::ErrorKind::Interrupted), Ok(4), Ok(1), Ok(2)].into_iter();
        let mut accepted = Vec::new();
        writer
            .write_all_at(&mut buffers.as_mut_slice(), |bufs, offset| {
                assert_eq!(offset, 11 + accepted.len() as u64);
                let n = returns.next().unwrap()?;
                accepted.extend(bufs.iter().flat_map(|buf| buf.iter().copied()).take(n));
                Ok(n)
            })
            .unwrap();
        assert_eq!(accepted, b"abcdefghi");
        assert_eq!((writer.calls, writer.offset), (5, 20));
    }

    #[test]
    fn zero_and_failed_writes_preserve_partial_counts() {
        let file = tempfile::tempfile().unwrap();
        for last in [Ok(0), Err(io::ErrorKind::StorageFull)] {
            let mut writer = PositionalWriter {
                file: &file,
                offset: 3,
                calls: 0,
            };
            let mut returns = [Ok(1), last].into_iter();
            let error = writer
                .write_all_at(&mut [IoSlice::new(b"abc")].as_mut_slice(), |_, _| {
                    returns.next().unwrap().map_err(Into::into)
                })
                .unwrap_err();
            assert_eq!(error.kind(), last.err().unwrap_or(io::ErrorKind::WriteZero));
            assert_eq!((writer.calls, writer.offset), (2, 4));
        }
    }
}
