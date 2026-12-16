//! Backend-owned player selection and platform launch.

use std::ffi::OsStr;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use serde::Serialize;
use tauri::Window;
use tauri_plugin_dialog::{DialogExt, MessageDialogButtons, MessageDialogResult};
use tokio::process::Child;
use tokio::sync::{Semaphore, oneshot};

use super::{PlaybackError, PlaybackResult};
use crate::settings_store::SettingsStore;

pub(crate) struct Picker {
    exclusive: Semaphore,
    pending: Mutex<Option<Selection>>,
    next_id: AtomicU64,
}

impl Default for Picker {
    fn default() -> Self {
        Self {
            exclusive: Semaphore::new(1),
            pending: Mutex::new(None),
            next_id: AtomicU64::new(1),
        }
    }
}

struct Selection {
    id: String,
    path: PathBuf,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct PlayerChoice {
    selection_id: Option<String>,
    player_path: Option<String>,
}

impl Picker {
    pub(super) async fn choose(
        &self,
        window: Window,
        current: Option<PathBuf>,
    ) -> PlaybackResult<PlayerChoice> {
        let _exclusive = self
            .exclusive
            .try_acquire()
            .map_err(|_| PlaybackError::PickerBusy)?;
        crate::lock(&self.pending).take();
        let (current, suggested) = tokio::task::spawn_blocking(move || {
            let current = current.and_then(|path| validate(path).ok());
            let suggested = current.is_none().then(suggested_player).flatten();
            (current, suggested)
        })
        .await
        .map_err(|_| PlaybackError::InvalidPlayer)?;
        let path = if let Some(path) = suggested {
            match select_suggestion(&window, &path).await? {
                SuggestedChoice::Use => Some(path),
                SuggestedChoice::Browse => pick_file(&window, Some(&path)).await?,
                SuggestedChoice::Cancel => None,
            }
        } else {
            pick_file(&window, current.as_deref()).await?
        };
        let Some(path) = path else {
            return Ok(PlayerChoice {
                selection_id: None,
                player_path: None,
            });
        };
        let path = tokio::task::spawn_blocking(move || validate(path))
            .await
            .map_err(|_| PlaybackError::InvalidPlayer)??;
        let id = self.next_id.fetch_add(1, Ordering::Relaxed).to_string();
        let player_path = path.to_string_lossy().into_owned();
        *crate::lock(&self.pending) = Some(Selection {
            id: id.clone(),
            path,
        });
        Ok(PlayerChoice {
            selection_id: Some(id),
            player_path: Some(player_path),
        })
    }

    pub(super) async fn save(
        &self,
        settings: Arc<SettingsStore>,
        id: String,
    ) -> PlaybackResult<PlayerChoice> {
        let _exclusive = self
            .exclusive
            .try_acquire()
            .map_err(|_| PlaybackError::PickerBusy)?;
        let selection = {
            let mut pending = crate::lock(&self.pending);
            if pending.as_ref().is_none_or(|selection| selection.id != id) {
                return Err(PlaybackError::InvalidSelection);
            }
            pending.take().ok_or(PlaybackError::InvalidSelection)?
        };
        let path = tokio::task::spawn_blocking(move || validate(selection.path))
            .await
            .map_err(|_| PlaybackError::InvalidPlayer)??;
        let player_path = path.to_string_lossy().into_owned();
        persist_player(settings, Some(path)).await?;
        Ok(PlayerChoice {
            selection_id: None,
            player_path: Some(player_path),
        })
    }

    pub(super) async fn reset(&self, settings: Arc<SettingsStore>) -> PlaybackResult<PlayerChoice> {
        let _exclusive = self
            .exclusive
            .try_acquire()
            .map_err(|_| PlaybackError::PickerBusy)?;
        crate::lock(&self.pending).take();
        persist_player(settings, None).await?;
        Ok(PlayerChoice {
            selection_id: None,
            player_path: None,
        })
    }
}

enum SuggestedChoice {
    Use,
    Browse,
    Cancel,
}

async fn select_suggestion(window: &Window, path: &Path) -> PlaybackResult<SuggestedChoice> {
    // Platform file pickers can ignore the selected filename. Offer a native
    // confirmation with the detected app selected by default.
    const USE: &str = "Use This Player";
    const BROWSE: &str = "Choose Another…";
    let (reply, result) = oneshot::channel();
    window
        .dialog()
        .message(format!("Use {} for playback?", path.display()))
        .title("Choose an external media player")
        .parent(window)
        .buttons(MessageDialogButtons::YesNoCancelCustom(
            USE.into(),
            BROWSE.into(),
            "Cancel".into(),
        ))
        .show_with_result(move |selected| {
            let _ = reply.send(selected);
        });
    match result.await.map_err(|_| PlaybackError::Unavailable)? {
        MessageDialogResult::Custom(label) if label == USE => Ok(SuggestedChoice::Use),
        MessageDialogResult::Yes | MessageDialogResult::Ok => Ok(SuggestedChoice::Use),
        MessageDialogResult::Custom(label) if label == BROWSE => Ok(SuggestedChoice::Browse),
        MessageDialogResult::No => Ok(SuggestedChoice::Browse),
        _ => Ok(SuggestedChoice::Cancel),
    }
}

async fn pick_file(window: &Window, suggestion: Option<&Path>) -> PlaybackResult<Option<PathBuf>> {
    let mut dialog = window
        .dialog()
        .file()
        .set_title("Choose an external media player")
        .set_parent(window);
    #[cfg(target_os = "macos")]
    {
        dialog = dialog.add_filter("Applications", &["app"]);
    }
    #[cfg(windows)]
    {
        dialog = dialog.add_filter("Executables", &["exe"]);
    }
    if let Some(path) = suggestion {
        if let Some(directory) = path.parent() {
            dialog = dialog.set_directory(directory);
        }
        if let Some(filename) = path.file_name().and_then(OsStr::to_str) {
            dialog = dialog.set_file_name(filename);
        }
    }
    let (reply, result) = oneshot::channel();
    dialog.pick_file(move |selected| {
        let _ = reply.send(selected);
    });
    let selected = result.await.map_err(|_| PlaybackError::Unavailable)?;
    selected
        .map(|path| path.into_path().map_err(|_| PlaybackError::InvalidPlayer))
        .transpose()
}

pub(super) fn validate(path: PathBuf) -> PlaybackResult<PathBuf> {
    if !path.is_absolute() || !valid_player(&path) || path.to_str().is_none() {
        return Err(PlaybackError::InvalidPlayer);
    }
    Ok(path)
}

#[cfg(target_os = "macos")]
fn valid_player(path: &Path) -> bool {
    path.extension()
        .and_then(OsStr::to_str)
        .is_some_and(|ext| ext.eq_ignore_ascii_case("app"))
        && path.join("Contents/Info.plist").is_file()
        && path.join("Contents/MacOS").is_dir()
}

#[cfg(windows)]
fn valid_player(path: &Path) -> bool {
    path.extension()
        .and_then(OsStr::to_str)
        .is_some_and(|ext| ext.eq_ignore_ascii_case("exe"))
        && path.is_file()
}

#[cfg(all(unix, not(target_os = "macos")))]
fn valid_player(path: &Path) -> bool {
    use std::os::unix::fs::PermissionsExt;
    path.metadata()
        .is_ok_and(|meta| meta.is_file() && meta.permissions().mode() & 0o111 != 0)
}

#[cfg(target_os = "macos")]
fn suggested_player() -> Option<PathBuf> {
    let apps = ["VLC.app", "IINA.app", "mpv.app"];
    let home = std::env::var_os("HOME").map(|home| PathBuf::from(home).join("Applications"));
    apps.iter()
        .flat_map(|app| {
            [Some(PathBuf::from("/Applications")), home.clone()]
                .into_iter()
                .flatten()
                .map(move |dir| dir.join(app))
        })
        .find(|path| valid_player(path))
}

#[cfg(windows)]
fn suggested_player() -> Option<PathBuf> {
    ["ProgramFiles", "ProgramFiles(x86)", "LOCALAPPDATA"]
        .into_iter()
        .filter_map(std::env::var_os)
        .flat_map(|directory| {
            let directory = PathBuf::from(directory);
            [
                "VideoLAN/VLC/vlc.exe",
                "mpv/mpv.exe",
                "Programs/mpv/mpv.exe",
            ]
            .into_iter()
            .map(move |name| directory.join(name))
        })
        .find(|path| path.is_absolute() && valid_player(path))
}

#[cfg(all(unix, not(target_os = "macos")))]
fn suggested_player() -> Option<PathBuf> {
    [
        "/usr/bin/vlc",
        "/usr/local/bin/vlc",
        "/usr/bin/mpv",
        "/usr/local/bin/mpv",
    ]
    .into_iter()
    .map(PathBuf::from)
    .find(|path| valid_player(path))
}

pub(super) fn launch(path: &Path, url: &str) -> std::io::Result<Option<Child>> {
    #[cfg(target_os = "macos")]
    let command = {
        let mut command = Command::new("/usr/bin/open");
        command.arg("-a").arg(path).arg("--");
        command
    };
    #[cfg(not(target_os = "macos"))]
    let command = Command::new(path);
    let mut command = tokio::process::Command::from(command);
    command
        .arg(url)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    if cfg!(target_os = "macos") {
        // Only the short-lived Launch Services helper is tied to the launch result.
        command.kill_on_drop(true);
    }
    let child = command.spawn()?;
    Ok(cfg!(target_os = "macos").then_some(child))
}

async fn persist_player(
    settings: Arc<SettingsStore>,
    player_path: Option<PathBuf>,
) -> PlaybackResult<()> {
    let permit = Arc::clone(&settings.edits)
        .acquire_owned()
        .await
        .map_err(|_| PlaybackError::SettingsWrite)?;
    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        let mut next = settings.snapshot();
        if next.player_path != player_path {
            next.player_path = player_path;
            settings
                .persist(next)
                .map_err(|_| PlaybackError::SettingsWrite)?;
        }
        Ok(())
    })
    .await
    .map_err(|_| PlaybackError::SettingsWrite)?
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::settings::{self, SavedSettings};

    #[tokio::test]
    async fn chosen_player_is_saved_once_and_reset_through_the_picker() {
        let dir = tempfile::tempdir().expect("settings directory");
        let settings_path = dir.path().join("settings.json");
        let player = dir.path().join(if cfg!(target_os = "macos") {
            "TestPlayer.app"
        } else if cfg!(windows) {
            "TestPlayer.exe"
        } else {
            "test-player"
        });
        #[cfg(target_os = "macos")]
        {
            std::fs::create_dir_all(player.join("Contents/MacOS")).expect("app bundle");
            std::fs::write(player.join("Contents/Info.plist"), []).expect("bundle info");
        }
        #[cfg(not(target_os = "macos"))]
        std::fs::write(&player, []).expect("player file");
        #[cfg(all(unix, not(target_os = "macos")))]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&player, std::fs::Permissions::from_mode(0o700))
                .expect("executable permissions");
        }

        let picker = Picker::default();
        let mut baseline = SavedSettings::default();
        baseline.app.start_paused = true;
        let store = Arc::new(SettingsStore::new(settings_path.clone(), Ok(baseline)));
        *crate::lock(&picker.pending) = Some(Selection {
            id: "1".into(),
            path: player.clone(),
        });
        assert!(matches!(
            picker
                .save(Arc::clone(&store), "/unselected/path".into())
                .await,
            Err(PlaybackError::InvalidSelection)
        ));
        let saved = picker
            .save(Arc::clone(&store), "1".into())
            .await
            .expect("save picked player");
        assert!(saved.selection_id.is_none());
        assert_eq!(saved.player_path.as_deref(), player.to_str());
        assert!(matches!(
            picker.save(Arc::clone(&store), "1".into()).await,
            Err(PlaybackError::InvalidSelection)
        ));
        let disk = settings::load(&settings_path).expect("reload settings");
        assert_eq!(disk.player_path, Some(player));
        assert!(disk.app.start_paused);
        assert!(
            picker
                .reset(store)
                .await
                .expect("reset player")
                .player_path
                .is_none()
        );
        assert!(
            settings::load(&settings_path)
                .expect("reload reset settings")
                .player_path
                .is_none()
        );
    }
}
