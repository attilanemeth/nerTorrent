//! Filesystem capacity for authorized download directories.

use std::path::PathBuf;
use std::sync::Arc;

use ntops::{FilesystemSpace, filesystem_space};
use serde_json::{Map, Value, json};

use super::{Context, arguments::opt_str};
use crate::paths::authorize_existing_ancestor;

pub(super) async fn get(ctx: &Context, args: &Map<String, Value>) -> Result<Value, String> {
    let path = opt_str(args, "path")?.ok_or("missing path")?;
    let space = query(ctx, PathBuf::from(path)).await?;
    Ok(json!({"path": path, "size-bytes": space.available, "total_size": space.total}))
}

pub(super) async fn query(ctx: &Context, path: PathBuf) -> Result<FilesystemSpace, String> {
    let allowed_dirs = Arc::clone(&ctx.allowed_dirs);
    tokio::task::spawn_blocking(move || {
        let ancestor =
            authorize_existing_ancestor(&allowed_dirs, &path).map_err(|e| format!("path {e}"))?;
        filesystem_space(&ancestor).map_err(|e| format!("cannot query disk space: {e}"))
    })
    .await
    .map_err(|e| format!("cannot query disk space: {e}"))?
}
