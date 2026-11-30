use std::borrow::Cow;
use std::path::{Path, PathBuf};

use crate::ResumeError;

pub(crate) fn encode(path: &Path) -> (Cow<'_, [u8]>, Option<i64>) {
    if let Some(path) = path.to_str() {
        return (Cow::Borrowed(path.as_bytes()), None);
    }
    #[cfg(unix)]
    {
        use std::os::unix::ffi::OsStrExt;
        (Cow::Borrowed(path.as_os_str().as_bytes()), Some(1))
    }
    #[cfg(windows)]
    {
        use std::os::windows::ffi::OsStrExt;
        let bytes = path
            .as_os_str()
            .encode_wide()
            .flat_map(u16::to_le_bytes)
            .collect();
        (Cow::Owned(bytes), Some(2))
    }
    #[cfg(not(any(unix, windows)))]
    {
        (
            Cow::Owned(path.to_string_lossy().into_owned().into_bytes()),
            None,
        )
    }
}

pub(crate) fn decode(bytes: &[u8], encoding: Option<i64>) -> Result<PathBuf, ResumeError> {
    const INVALID_PATH: ResumeError = ResumeError::InvalidField("save_path");
    if bytes.is_empty() {
        return Err(INVALID_PATH);
    }
    match encoding {
        None if !bytes.contains(&0) => std::str::from_utf8(bytes)
            .map(PathBuf::from)
            .map_err(|_| INVALID_PATH),
        None => Err(INVALID_PATH),
        #[cfg(unix)]
        Some(1) => {
            use std::ffi::OsString;
            use std::os::unix::ffi::OsStringExt;
            if bytes.contains(&0) || std::str::from_utf8(bytes).is_ok() {
                return Err(INVALID_PATH);
            }
            Ok(PathBuf::from(OsString::from_vec(bytes.to_vec())))
        }
        #[cfg(windows)]
        Some(2) => {
            use std::ffi::OsString;
            use std::os::windows::ffi::OsStringExt;
            let (words, spare) = bytes.as_chunks::<2>();
            let wide: Vec<_> = words.iter().copied().map(u16::from_le_bytes).collect();
            if !spare.is_empty() || wide.contains(&0) {
                return Err(INVALID_PATH);
            }
            let path = OsString::from_wide(&wide);
            if path.to_str().is_some() {
                return Err(INVALID_PATH);
            }
            Ok(PathBuf::from(path))
        }
        Some(_) => Err(ResumeError::InvalidField("save_path_encoding")),
    }
}
