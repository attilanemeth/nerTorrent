//! Tauri commands and their playback-specific JSON projections.

use std::sync::Arc;

use nt_api::snapshot::ContentReason;
use nt_api::{FileIndex, TorrentId};
use nt_engine::Engine;
use serde::{Deserialize, Serialize};
use tauri::{State, Window};

use crate::AppState;

use super::{
    PlayInput, PlaybackError, PlaybackList, PlaybackResult, PlaybackStatus, TorrentKey,
    candidate_error, player, user_paused,
};

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Preparation {
    generation: u64,
    id: TorrentId,
    info_hash: String,
    count: usize,
    candidate: Option<CandidateView>,
    resume_required: bool,
    player_configured: bool,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct CandidateView {
    index: FileIndex,
    // Preserve lengths above JavaScript's safe integer limit.
    length: String,
    extension: &'static str,
    visible_file_path: String,
    content_reason: Option<ContentReason>,
    skipped: bool,
}

fn source(state: &AppState, generation: u64, hash: Option<&str>) -> PlaybackResult<Arc<Engine>> {
    // At most the two full digests and their structural separators.
    if hash.is_some_and(|hash| hash.len() > 128) {
        return Err(PlaybackError::InvalidFile);
    }
    let (engine, current) = state
        .snapshot_source()
        .map_err(|_| PlaybackError::Unavailable)?;
    if current != generation {
        return Err(PlaybackError::StaleGeneration);
    }
    Ok(engine)
}

#[tauri::command]
pub(crate) async fn prepare_playback(
    state: State<'_, AppState>,
    generation: u64,
    id: TorrentId,
    info_hash: Option<String>,
    index: Option<FileIndex>,
) -> PlaybackResult<Preparation> {
    let engine = source(&state, generation, info_hash.as_deref())?;
    let selection = ntops::playback_candidate(&engine, id, info_hash.as_deref(), index)
        .await
        .map_err(candidate_error)?;
    let resume_required = user_paused(&engine, id)?;
    source(&state, generation, None)?;
    Ok(Preparation {
        generation,
        id,
        info_hash: selection.info_hash,
        count: selection.count,
        candidate: selection.candidate.map(|file| CandidateView {
            index: file.index,
            length: file.length.to_string(),
            extension: file.media.extension,
            visible_file_path: file.visible_file_path,
            content_reason: file.content_reason,
            skipped: file.skipped,
        }),
        resume_required,
        player_configured: state.settings.player_path().is_some(),
    })
}

#[tauri::command]
pub(crate) async fn play_file(
    state: State<'_, AppState>,
    request: tauri::ipc::Request<'_>,
) -> PlaybackResult<PlaybackStatus> {
    let tauri::ipc::InvokeBody::Json(body) = request.body() else {
        return Err(PlaybackError::InvalidArguments);
    };
    let input = PlayInput::deserialize(body).map_err(|_| PlaybackError::InvalidArguments)?;
    let engine = source(&state, input.generation, Some(&input.info_hash))?;
    let path = state
        .settings
        .player_path()
        .ok_or(PlaybackError::PlayerRequired)?;
    state
        .playback
        .play(
            engine,
            TorrentKey {
                generation: input.generation,
                id: input.id,
            },
            input,
            path,
        )
        .await
}

#[tauri::command]
pub(crate) async fn get_playbacks(state: State<'_, AppState>) -> PlaybackResult<PlaybackList> {
    state
        .playback
        .registry
        .list()
        .await
        .ok_or(PlaybackError::Unavailable)
}

#[tauri::command]
pub(crate) async fn stop_playback(
    state: State<'_, AppState>,
    stream_id: String,
) -> PlaybackResult<()> {
    let id: u64 = stream_id
        .parse()
        .map_err(|_| PlaybackError::InvalidSelection)?;
    if id.to_string() != stream_id {
        return Err(PlaybackError::InvalidSelection);
    }
    state.playback.registry.stop(id, None).await;
    Ok(())
}

#[tauri::command]
pub(crate) async fn choose_player(
    state: State<'_, AppState>,
    window: Window,
    selection_id: Option<String>,
    reset: Option<bool>,
) -> PlaybackResult<player::PlayerChoice> {
    let picker = Arc::clone(&state.playback.picker);
    let settings = Arc::clone(&state.settings);
    match (selection_id, reset.unwrap_or(false)) {
        (None, false) => picker.choose(window, settings.player_path()).await,
        (Some(selection), false) => picker.save(settings, selection).await,
        (None, true) => picker.reset(settings).await,
        (Some(_), true) => Err(PlaybackError::InvalidSelection),
    }
}
