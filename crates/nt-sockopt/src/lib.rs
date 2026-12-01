//! Platform wrapper for the TCP receive readiness low-water mark.

#![deny(unsafe_code)]

use std::io;

/// Sets the receive low-water mark on a Linux or Android socket.
///
/// The byte count is clamped to `1..=i32::MAX`.
///
/// # Errors
///
/// Returns the OS error if the socket option cannot be set.
#[cfg(any(target_os = "linux", target_os = "android"))]
#[allow(unsafe_code)]
pub fn set_recv_lowat(sock: &impl std::os::fd::AsFd, bytes: u32) -> io::Result<()> {
    use std::os::fd::AsRawFd;

    let fd = sock.as_fd();
    let value = bytes.clamp(1, i32::MAX as u32) as libc::c_int;
    // SAFETY: BorrowedFd keeps the descriptor open for the call. The pointer refers to a
    // local c_int that outlives the call, and the length is exactly sizeof(c_int).
    // The kernel copies the value and does not retain the pointer.
    let result = unsafe {
        libc::setsockopt(
            fd.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_RCVLOWAT,
            (&raw const value).cast::<libc::c_void>(),
            size_of::<libc::c_int>() as libc::socklen_t,
        )
    };
    if result == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

/// Receive low-water mark changes are a no-op on this platform.
#[cfg(all(unix, not(any(target_os = "linux", target_os = "android"))))]
pub fn set_recv_lowat(_sock: &impl std::os::fd::AsFd, _bytes: u32) -> io::Result<()> {
    Ok(())
}

/// Receive low-water mark changes are a no-op on Windows.
#[cfg(windows)]
pub fn set_recv_lowat(_sock: &impl std::os::windows::io::AsSocket, _bytes: u32) -> io::Result<()> {
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::{Ipv4Addr, TcpListener, TcpStream};

    fn tcp_pair() -> io::Result<(TcpStream, TcpStream)> {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
        let writer = TcpStream::connect(listener.local_addr()?)?;
        let (reader, _) = listener.accept()?;
        Ok((reader, writer))
    }

    #[test]
    fn sets_and_resets_the_option() -> io::Result<()> {
        let (reader, _) = tcp_pair()?;
        set_recv_lowat(&reader, 4096)?;
        set_recv_lowat(&reader, 0)?;
        set_recv_lowat(&reader, u32::MAX)?;
        set_recv_lowat(&reader, 1)
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn poll_is_readable_at_the_threshold_after_lowering_and_at_eof() -> io::Result<()> {
        use rustix::event::{PollFd, PollFlags, Timespec, poll};
        use std::io::{Read, Write};
        use std::net::Shutdown;
        use std::time::Duration;

        let (mut reader, mut writer) = tcp_pair()?;
        writer.set_nodelay(true)?;
        reader.set_read_timeout(Some(Duration::from_secs(5)))?;
        set_recv_lowat(&reader, 4)?;
        let is_readable = |reader: &TcpStream| -> io::Result<bool> {
            let mut fds = [PollFd::new(reader, PollFlags::IN)];
            let timeout = Timespec {
                tv_sec: 5,
                tv_nsec: 0,
            };
            Ok(poll(&mut fds, Some(&timeout))? == 1 && fds[0].revents().contains(PollFlags::IN))
        };

        writer.write_all(b"a")?;
        assert_eq!(reader.peek(&mut [0])?, 1);
        // Linux may report readability early under receive-window or memory pressure.
        writer.write_all(b"bcd")?;
        assert!(is_readable(&reader)?);
        let mut bytes = [0; 4];
        reader.read_exact(&mut bytes)?;
        assert_eq!(&bytes, b"abcd");

        writer.write_all(b"e")?;
        assert_eq!(reader.peek(&mut [0])?, 1);
        set_recv_lowat(&reader, 1)?;
        assert!(is_readable(&reader)?);
        reader.read_exact(&mut bytes[..1])?;
        assert_eq!(bytes[0], b'e');

        set_recv_lowat(&reader, 4)?;
        writer.write_all(b"f")?;
        writer.shutdown(Shutdown::Write)?;
        assert!(is_readable(&reader)?);
        assert_eq!(reader.read(&mut bytes)?, 1);
        assert_eq!(bytes[0], b'f');
        assert_eq!(reader.read(&mut bytes)?, 0);
        Ok(())
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn tokio_readable_completes_when_bytes_reach_the_threshold() -> io::Result<()> {
        use std::io::Write;

        check_tokio_readability(|_, writer| writer.write_all(b"bcd"), b"abcd").await
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn lowering_the_threshold_wakes_tokio_readable_with_bytes_queued() -> io::Result<()> {
        check_tokio_readability(|reader, _| set_recv_lowat(reader, 1), b"a").await
    }

    #[cfg(target_os = "linux")]
    async fn check_tokio_readability(
        complete: impl FnOnce(&tokio::net::TcpStream, &mut TcpStream) -> io::Result<()>,
        expected: &[u8],
    ) -> io::Result<()> {
        use std::future::poll_fn;
        use std::io::Write;
        use std::pin::pin;
        use std::task::Poll;
        use std::time::Duration;

        use tokio::io::AsyncReadExt;
        use tokio::time::{sleep, timeout};

        let (reader, mut writer) = tcp_pair()?;
        set_recv_lowat(&reader, 4)?;
        reader.set_nonblocking(true)?;
        writer.set_nonblocking(true)?;
        writer.set_nodelay(true)?;
        let mut reader = tokio::net::TcpStream::from_std(reader)?;
        writer.write_all(b"a")?;

        timeout(Duration::from_secs(5), async {
            let wait_for_queued_bytes = async |count| -> io::Result<()> {
                while rustix::io::ioctl_fionread(&reader)? < count {
                    sleep(Duration::from_millis(1)).await;
                }
                Ok(())
            };
            wait_for_queued_bytes(1).await?;
            {
                let mut readable = pin!(reader.readable());
                // Register the waiter before changing the socket. Early readiness is valid,
                // so only await the same future again if its first poll was pending.
                let readiness = poll_fn(|cx| Poll::Ready(readable.as_mut().poll(cx))).await;
                complete(&reader, &mut writer)?;
                match readiness {
                    Poll::Ready(result) => result?,
                    Poll::Pending => readable.await?,
                }
            }
            // An early readiness event may be cached. Leave all bytes queued until the
            // complete payload is present, so the read can consume them in one pass.
            wait_for_queued_bytes(expected.len() as u64).await?;
            let mut actual = vec![0; expected.len()];
            reader.read_exact(&mut actual).await?;
            assert_eq!(actual, expected);
            Ok(())
        })
        .await?
    }
}
