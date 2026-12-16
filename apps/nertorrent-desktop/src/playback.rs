//! Desktop playback IPC and torrent-scoped control operations.

mod body;
pub(crate) mod ipc;
mod lanes;
mod player;
mod registry;
mod request;
mod server;
#[cfg(test)]
mod tests;

use std::fmt;
use std::path::PathBuf;
use std::sync::Arc;

use nt_api::command::{Command, CommandErrorCode, FilePriority};
use nt_api::read::ReadError;
use nt_api::snapshot::{Snapshot, TorrentRow, TorrentState};
use nt_api::{FileIndex, TorrentId};
use nt_engine::Engine;
use serde::{Deserialize, Serialize, Serializer};
use tokio::sync::Semaphore;

use lanes::Lanes;
use registry::{Handle, Launch, Start, Stream};

pub(crate) const EVENT: &str = "playback-status";

async fn canceled(stopped: &mut tokio::sync::watch::Receiver<bool>) {
    let _ = stopped.wait_for(|stopped| *stopped).await;
}

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
struct TorrentKey {
    generation: u64,
    id: TorrentId,
}

#[derive(Clone)]
pub(crate) struct PlaybackService {
    registry: Handle,
    lanes: Arc<Lanes>,
    launchers: Arc<Semaphore>,
    picker: Arc<player::Picker>,
}

impl PlaybackService {
    pub fn new(generation: Option<u64>, emit: impl Fn(PlaybackEvent) + Send + 'static) -> Self {
        let lanes = Arc::new(Lanes::default());
        Self {
            registry: Handle::spawn(generation, Arc::clone(&lanes), emit),
            lanes,
            launchers: Arc::new(Semaphore::new(4)),
            picker: Arc::new(player::Picker::default()),
        }
    }

    pub async fn set_generation(&self, generation: Option<u64>) {
        self.registry.set_generation(generation).await;
    }

    pub async fn shutdown(&self) {
        self.registry.shutdown().await;
    }

    pub async fn reconcile(&self, generation: u64, snapshot: Arc<Snapshot>) {
        self.registry.reconcile(generation, snapshot).await;
    }

    pub async fn pause(
        &self,
        engine: Arc<Engine>,
        generation: u64,
        id: TorrentId,
    ) -> Result<(), String> {
        self.control(engine, TorrentKey { generation, id }, Command::Pause { id })
            .await
    }

    pub async fn remove(
        &self,
        engine: Arc<Engine>,
        generation: u64,
        id: TorrentId,
        delete_files: bool,
    ) -> Result<(), String> {
        self.control(
            engine,
            TorrentKey { generation, id },
            Command::Remove { id, delete_files },
        )
        .await
    }

    async fn control(
        &self,
        engine: Arc<Engine>,
        key: TorrentKey,
        command: Command,
    ) -> Result<(), String> {
        let registry = self.registry.clone();
        self.lanes
            .run_control(key, async move {
                if matches!(command, Command::Pause { .. }) {
                    registry.revoke_torrent(key).await;
                }
                let removing = matches!(command, Command::Remove { .. });
                engine
                    .command(command)
                    .await
                    .map_err(|error| error.message)?;
                if removing {
                    registry.revoke_torrent(key).await;
                }
                Ok(())
            })
            .await
            .ok_or_else(|| PlaybackError::Unavailable.to_string())?
    }

    async fn play(
        &self,
        engine: Arc<Engine>,
        key: TorrentKey,
        input: PlayInput,
        path: PathBuf,
    ) -> PlaybackResult<PlaybackStatus> {
        let launcher = Arc::clone(&self.launchers)
            .try_acquire_owned()
            .map_err(|_| PlaybackError::Busy)?;
        let service = self.clone();
        // Keep ownership of launch and rollback if IPC is dropped during selection or launch.
        tokio::spawn(async move {
            let _launcher = launcher;
            let path = tokio::task::spawn_blocking(move || player::validate(path))
                .await
                .map_err(|_| PlaybackError::InvalidPlayer)??;
            let registry = service.registry.clone();
            let launch = service
                .lanes
                .run(key, async move {
                    let info_hash = input.info_hash;
                    let selection = ntops::playback_candidate(
                        &engine,
                        key.id,
                        Some(&info_hash),
                        Some(input.index),
                    )
                    .await
                    .map_err(candidate_error)?;
                    let candidate = selection.candidate.ok_or(PlaybackError::InvalidFile)?;
                    let paused = user_paused(&engine, key.id)?;
                    if paused && !input.resume_confirmed {
                        return Err(PlaybackError::ResumeConfirmationRequired);
                    }
                    if candidate.content_reason.is_some() && !input.confirmed {
                        return Err(PlaybackError::ContentConfirmationRequired);
                    }
                    if candidate.skipped {
                        if !input.unskip {
                            return Err(PlaybackError::UnskipConfirmationRequired);
                        }
                        engine
                            .command(Command::SetFilePriorities {
                                id: key.id,
                                files: vec![(candidate.index, FilePriority::Normal)],
                            })
                            .await
                            .map_err(candidate_error)?;
                    }
                    registry
                        .start(Start {
                            key,
                            engine,
                            info_hash,
                            file: candidate,
                            resume_consent: paused,
                        })
                        .await
                })
                .await
                .ok_or(PlaybackError::Unavailable)??;
            service
                .launch_with(launch, move |url| player::launch(&path, url))
                .await
        })
        .await
        .map_err(|_| PlaybackError::Unavailable)?
    }

    async fn launch_with(
        &self,
        launch: Launch,
        run: impl FnOnce(&str) -> std::io::Result<Option<tokio::process::Child>> + Send + 'static,
    ) -> PlaybackResult<PlaybackStatus> {
        let stream_id = launch.stream.stream_id;
        let mut stopped = launch.stream.stopped.clone();
        let launch_cancel = stopped.clone();
        let launched = tokio::task::spawn_blocking(move || {
            if *launch_cancel.borrow() {
                return Err(PlaybackError::Canceled);
            }
            run(&launch.url).map_err(|_| PlaybackError::PlayerLaunch)
        });
        let result = tokio::select! {
            biased;
            _ = stopped.wait_for(|stopped| *stopped) => return Err(PlaybackError::Canceled),
            result = async {
                match launched.await {
                    Ok(Ok(Some(mut child))) => {
                        match tokio::time::timeout(std::time::Duration::from_secs(15), child.wait()).await {
                            Ok(Ok(status)) if status.success() => Ok(()),
                            _ => Err(PlaybackError::PlayerLaunch),
                        }
                    }
                    Ok(Ok(None)) => Ok(()),
                    Ok(Err(PlaybackError::Canceled)) => Err(PlaybackError::Canceled),
                    _ => Err(PlaybackError::PlayerLaunch),
                }
            } => result,
        };
        if let Err(error) = result {
            self.registry.stop(stream_id, Some(error)).await;
            return Err(error);
        }
        Ok(launch.status)
    }
}

pub(crate) type PlaybackEvent = PlaybackStatus;
type PlaybackResult<T> = Result<T, PlaybackError>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PlaybackError {
    StaleGeneration,
    InvalidArguments,
    InvalidFile,
    Busy,
    Unavailable,
    StreamLimit,
    Listener,
    ResumeConfirmationRequired,
    ContentConfirmationRequired,
    UnskipConfirmationRequired,
    PlayerRequired,
    InvalidPlayer,
    PickerBusy,
    InvalidSelection,
    SettingsWrite,
    PlayerLaunch,
    Canceled,
    PieceTimeout,
    Read(ReadError),
}

impl PlaybackError {
    fn code(self) -> &'static str {
        match self {
            Self::StaleGeneration => "stale_generation",
            Self::InvalidArguments => "invalid_arguments",
            Self::InvalidFile => "invalid_file",
            Self::Busy => "busy",
            Self::Unavailable => "unavailable",
            Self::StreamLimit => "stream_limit",
            Self::Listener => "listener",
            Self::ResumeConfirmationRequired => "resume_confirmation_required",
            Self::ContentConfirmationRequired => "content_confirmation_required",
            Self::UnskipConfirmationRequired => "unskip_confirmation_required",
            Self::PlayerRequired => "player_required",
            Self::InvalidPlayer => "invalid_player",
            Self::PickerBusy => "picker_busy",
            Self::InvalidSelection => "invalid_selection",
            Self::SettingsWrite => "settings_write",
            Self::PlayerLaunch => "player_launch",
            Self::Canceled => "canceled",
            Self::PieceTimeout => "piece_timeout",
            Self::Read(error) => match error {
                ReadError::NotFound => "torrent_not_found",
                ReadError::InvalidFile => "invalid_file",
                ReadError::Stopped => "stopped",
                ReadError::InvalidRange => "invalid_range",
                ReadError::Skipped => "skipped",
                ReadError::Paused => "paused",
                ReadError::Superseded => "superseded",
                ReadError::Busy => "busy",
                ReadError::Queued => "queued",
                ReadError::NoMetadata => "no_metadata",
                ReadError::StorageUnavailable => "storage_unavailable",
                ReadError::EngineStopped => "engine_stopped",
                _ => "read_failed",
            },
        }
    }
}

impl fmt::Display for PlaybackError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let message = match self {
            Self::StaleGeneration => "The engine changed. Reload the torrent and try again.",
            Self::InvalidArguments => "Invalid playback arguments.",
            Self::InvalidFile => "This file is unavailable for playback. Reload the file list.",
            Self::Busy => "The torrent or playback service is busy. Try again.",
            Self::Unavailable => "Playback is currently unavailable.",
            Self::StreamLimit => "Stop another playback before starting this one.",
            Self::Listener => "Could not start the local playback server.",
            Self::ResumeConfirmationRequired => "Confirm that playback may resume this torrent.",
            Self::ContentConfirmationRequired => "Confirm playback of the flagged file.",
            Self::UnskipConfirmationRequired => "Confirm downloading this skipped file.",
            Self::PlayerRequired => "Choose an external media player.",
            Self::InvalidPlayer => "Choose an installed, executable media player.",
            Self::PickerBusy => "The player picker is already open.",
            Self::InvalidSelection => "The player selection is no longer available.",
            Self::SettingsWrite => "The player setting could not be saved.",
            Self::PlayerLaunch => "The media player could not be launched.",
            Self::Canceled => "Playback was stopped.",
            Self::PieceTimeout => "Timed out waiting for verified data. Try playback again.",
            Self::Read(error) => return error.fmt(f),
        };
        f.write_str(message)
    }
}

impl std::error::Error for PlaybackError {}

impl Serialize for PlaybackError {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        #[derive(Serialize)]
        struct ErrorView {
            code: &'static str,
            message: String,
        }
        ErrorView {
            code: self.code(),
            message: self.to_string(),
        }
        .serialize(serializer)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(tag = "status", content = "error", rename_all = "snake_case")]
enum FlowStatus {
    StartingPlayer,
    Buffering,
    WaitingForDownloadSlot,
    Streaming,
    Error(PlaybackError),
    Stopped,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct PlaybackStatus {
    generation: u64,
    id: TorrentId,
    info_hash: String,
    index: FileIndex,
    stream_id: String,
    revision: u64,
    active: bool,
    #[serde(flatten)]
    flow: FlowStatus,
}

impl PlaybackStatus {
    fn new(stream: &Stream, revision: u64, flow: FlowStatus) -> Self {
        Self {
            generation: stream.key.generation,
            id: stream.key.id,
            info_hash: stream.info_hash.clone(),
            index: stream.index,
            stream_id: stream.stream_id.to_string(),
            revision,
            active: true,
            flow,
        }
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct PlaybackList {
    revision: u64,
    playbacks: Vec<PlaybackStatus>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct PlayInput {
    generation: u64,
    id: TorrentId,
    info_hash: String,
    index: FileIndex,
    confirmed: bool,
    unskip: bool,
    resume_confirmed: bool,
}

fn candidate_error(error: nt_api::command::CommandError) -> PlaybackError {
    match error.code {
        CommandErrorCode::NotFound => PlaybackError::Read(ReadError::NotFound),
        CommandErrorCode::InvalidInput => PlaybackError::InvalidFile,
        CommandErrorCode::Busy | CommandErrorCode::InvalidState => PlaybackError::Busy,
        CommandErrorCode::EngineStopped => PlaybackError::Unavailable,
        _ => PlaybackError::Read(ReadError::Io),
    }
}

fn is_user_paused(row: &TorrentRow) -> bool {
    row.state == TorrentState::Paused && !row.seeding_goal_reached
}

fn user_paused(engine: &Engine, id: TorrentId) -> PlaybackResult<bool> {
    let snapshot = engine.snapshot();
    let torrent = snapshot
        .torrents
        .get(&id)
        .ok_or(PlaybackError::Read(ReadError::NotFound))?;
    Ok(is_user_paused(&torrent.row))
}
