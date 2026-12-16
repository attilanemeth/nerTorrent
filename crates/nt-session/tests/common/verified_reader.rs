use std::sync::Arc;

use nt_session::{MAX_READ_CHUNK, ReaderError, SessionReader, TorrentHandle};
use tokio::sync::Semaphore;

pub async fn open(handle: &TorrentHandle, file: usize) -> Result<SessionReader, ReaderError> {
    handle
        .open_verified_read(
            file,
            None,
            std::array::from_fn(|_| Arc::new(Semaphore::new(1)).try_acquire_owned().unwrap()),
            Arc::new(Semaphore::new(2 * MAX_READ_CHUNK)),
            2,
            None,
        )
        .await
}
