//! Filesystem capacity for authorized download directories.

use std::path::PathBuf;
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use ntops::{FilesystemSpace, filesystem_space};
use serde_json::{Map, Value, json};
use tokio::sync::Semaphore;

use super::{Context, arguments::opt_str};
use crate::paths::authorize_existing_ancestor;

// Capacity is optional display information. A disconnected mount must not consume
// a GUI's entire RPC timeout, or accumulate a blocking thread on every refresh.
const QUERY_DEADLINE: Duration = Duration::from_secs(1);
const MAX_QUERIES: usize = 2;
const UNAVAILABLE: &str = "disk space is temporarily unavailable (query timed out)";
static QUERY_SLOTS: LazyLock<Arc<Semaphore>> =
    LazyLock::new(|| Arc::new(Semaphore::new(MAX_QUERIES)));

pub(super) async fn get(ctx: &Context, args: &Map<String, Value>) -> Result<Value, String> {
    let path = opt_str(args, "path")?.ok_or("missing path")?;
    let space = query(ctx, PathBuf::from(path)).await?;
    Ok(json!({"path": path, "size-bytes": space.available, "total_size": space.total}))
}

pub(super) async fn query(ctx: &Context, path: PathBuf) -> Result<FilesystemSpace, String> {
    let allowed_dirs = Arc::clone(&ctx.allowed_dirs);
    run_query(Arc::clone(&QUERY_SLOTS), move || {
        let ancestor =
            authorize_existing_ancestor(&allowed_dirs, &path).map_err(|e| format!("path {e}"))?;
        filesystem_space(&ancestor).map_err(|e| format!("cannot query disk space: {e}"))
    })
    .await
}

async fn run_query(
    slots: Arc<Semaphore>,
    inspect: impl FnOnce() -> Result<FilesystemSpace, String> + Send + 'static,
) -> Result<FilesystemSpace, String> {
    tokio::time::timeout(QUERY_DEADLINE, async move {
        let permit = slots
            .acquire_owned()
            .await
            .map_err(|_| "disk space queries have stopped".to_owned())?;
        tokio::task::spawn_blocking(move || {
            // Timing out or cancelling the request cannot cancel a filesystem
            // syscall. Keep its slot until the blocking closure actually returns.
            let _permit = permit;
            inspect()
        })
        .await
        .map_err(|e| format!("cannot query disk space: {e}"))?
    })
    .await
    .map_err(|_| UNAVAILABLE.to_owned())?
}

#[cfg(test)]
mod tests;
