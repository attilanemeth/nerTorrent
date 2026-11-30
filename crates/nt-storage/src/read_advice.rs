use std::cell::Cell;
use std::fs::File;
use std::mem::DropGuard;
use std::num::NonZeroU64;
use std::sync::Once;

use rustix::fs::{Advice, fadvise};

thread_local! {
    static VERIFYING: Cell<bool> = const { Cell::new(false) };
}

pub(crate) fn verifying<T>(read: impl FnOnce() -> T) -> T {
    // Scope the hint to the synchronous read so it reaches file handles through
    // storage wrappers.
    VERIFYING.with(|verifying| {
        let _restore = DropGuard::new(verifying.replace(true), |old| verifying.set(old));
        read()
    })
}

/// Advisory state belongs to the open descriptor. A cached descriptor keeps
/// its setting until it closes, including if it is later used for seeding.
#[derive(Debug, Default)]
pub(crate) struct ReadAdvice {
    sequential: Once,
}

impl ReadAdvice {
    pub(crate) fn before_read(&self, file: &File, file_len: impl FnOnce() -> u64) {
        if VERIFYING.get() {
            // Concurrent check jobs share handles. Finish the attempt before
            // any of them reads, including when a later piece wins the race.
            self.sequential.call_once(|| {
                let _ = fadvise(file, 0, NonZeroU64::new(file_len()), Advice::Sequential);
            });
        }
    }

    #[cfg(test)]
    pub(crate) fn attempted(&self) -> bool {
        self.sequential.is_completed()
    }
}
