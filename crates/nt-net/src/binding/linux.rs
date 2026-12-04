use std::{io, num::NonZeroU32};

use nix::errno::Errno;

use super::unavailable;

pub(super) fn bind_with_fallback(
    indexed_bind: io::Result<()>,
    saved_index: NonZeroU32,
    bind_by_name: impl FnOnce() -> io::Result<()>,
    bound_device: impl FnOnce() -> io::Result<Option<Vec<u8>>>,
    index_of: impl FnOnce(&[u8]) -> nix::Result<u32>,
) -> io::Result<()> {
    match indexed_bind {
        Err(error) if error.raw_os_error() == Some(Errno::ENOPROTOOPT as i32) => {}
        result => return result,
    }

    bind_by_name()?;
    // Only the device read back from this socket can verify its name-based pin.
    let device = bound_device()?.ok_or_else(unavailable)?;
    if index_of(&device)? != saved_index.get() {
        return Err(unavailable());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use super::*;

    const SAVED_INDEX: NonZeroU32 = NonZeroU32::new(7).unwrap();

    fn legacy_bind(bound_index: u32) -> io::Result<()> {
        let bound = Cell::new(false);
        bind_with_fallback(
            Err(Errno::ENOPROTOOPT.into()),
            SAVED_INDEX,
            || {
                bound.set(true);
                Ok(())
            },
            || {
                assert!(bound.get(), "read the device after binding by name");
                Ok(Some(b"bound-vpn".to_vec()))
            },
            |name| {
                assert_eq!(name, b"bound-vpn");
                Ok(bound_index)
            },
        )
    }

    #[test]
    fn legacy_bind_accepts_matching_device_index() {
        legacy_bind(SAVED_INDEX.get()).unwrap();
    }

    #[test]
    fn legacy_bind_rejects_mismatched_device_index() {
        let error = legacy_bind(SAVED_INDEX.get() + 1).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::AddrNotAvailable);
    }

    #[test]
    fn legacy_bind_rejects_missing_bound_device() {
        let error = bind_with_fallback(
            Err(Errno::ENOPROTOOPT.into()),
            SAVED_INDEX,
            || Ok(()),
            || Ok(None),
            |_| panic!("no device was read back"),
        )
        .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::AddrNotAvailable);
    }

    #[test]
    fn fallback_requires_enoprotoopt() {
        for error in [
            None,
            Some(Errno::EPERM),
            Some(Errno::ENODEV),
            Some(Errno::EOPNOTSUPP),
        ] {
            let result = bind_with_fallback(
                error.map_or(Ok(()), |error| Err(error.into())),
                SAVED_INDEX,
                || panic!("name-based binding requires ENOPROTOOPT"),
                || panic!("no name-based binding to verify"),
                |_| panic!("no name-based binding to verify"),
            );
            assert_eq!(
                result.map_err(|error| error.raw_os_error()),
                error.map_or(Ok(()), |error| Err(Some(error as i32))),
            );
        }
    }
}
