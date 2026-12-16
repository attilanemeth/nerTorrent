#![allow(clippy::unwrap_used)]

use std::fs::{self, File};
use std::process::Command;

#[test]
fn state_directory_lock_documentation_scopes_cli_downloads() {
    let changelog = include_str!("../../../CHANGELOG.md");
    let entry = changelog
        .lines()
        .find(|line| line.contains("state directory") && line.contains("saved torrent list"))
        .expect("state directory lock release note");
    assert!(entry.contains("desktop app and `ntd`"), "{entry}");

    let guide = include_str!("../../../docs/ENGINE_API.md");
    let cli = guide
        .split("\n- ")
        .find(|paragraph| paragraph.contains("`nt download-batch`"))
        .expect("CLI state directory lock exception");
    for detail in [
        "`nt download`",
        "bypass `.lock`",
        "`--state-dir`",
        "`--no-state`",
    ] {
        assert!(cli.contains(detail), "{cli}");
    }
}

#[test]
fn exits_with_a_clear_error_when_the_state_directory_is_locked() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    fs::create_dir(&state).unwrap();
    let lock = File::create(state.join(".lock")).unwrap();
    lock.try_lock().unwrap();
    let config = work.path().join("ntd.toml");
    // A missing blocklist prevents the daemon from serving if the lock check regresses.
    fs::write(
        &config,
        format!(
            "state_dir = {:?}\ndownload_dir = {:?}\n[engine]\nip_filter_path = {:?}\n",
            state,
            work.path().join("downloads"),
            work.path().join("missing-filter")
        ),
    )
    .unwrap();

    let output = Command::new(env!("CARGO_BIN_EXE_ntd"))
        .arg("--config")
        .arg(config)
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&output.stderr);
    let state = state.canonicalize().unwrap();
    assert!(
        stderr.contains(&format!(
            "ntd: cannot start the engine: state directory {} is in use by another nertorrent instance",
            state.display()
        )),
        "{stderr}"
    );
}

#[test]
fn rejects_malformed_or_unreadable_settings_before_starting_the_engine() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    fs::create_dir(&state).unwrap();
    // Engine::start would report the lock before restoring any torrents.
    let lock = File::create(state.join(".lock")).unwrap();
    lock.try_lock().unwrap();
    let settings = state.join("ntd.json");
    let config = work.path().join("ntd.toml");
    fs::write(
        &config,
        format!(
            "state_dir = {:?}\ndownload_dir = {:?}\n",
            state,
            work.path().join("downloads")
        ),
    )
    .unwrap();
    let stderr = || {
        let output = Command::new(env!("CARGO_BIN_EXE_ntd"))
            .arg("--config")
            .arg(&config)
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(1));
        String::from_utf8(output.stderr).unwrap()
    };

    fs::write(&settings, b"broken json").unwrap();
    let malformed = stderr();
    assert!(
        malformed.contains(&format!("ntd: {}:", settings.display()))
            && malformed.contains("fix or delete the file"),
        "{malformed}"
    );

    fs::remove_file(&settings).unwrap();
    fs::create_dir(&settings).unwrap();
    let unreadable = stderr();
    assert!(
        unreadable.contains(&format!("ntd: cannot read {}:", settings.display())),
        "{unreadable}"
    );
}

#[test]
fn rejects_watch_folders_inside_state_dir_before_preparing_directories() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    let config = work.path().join("ntd.toml");
    fs::write(
        &config,
        format!(
            "state_dir = {:?}\ndownload_dir = {:?}\n[[watch]]\ndir = {:?}\n",
            state,
            work.path().join("downloads"),
            state.join("incoming")
        ),
    )
    .unwrap();

    let output = Command::new(env!("CARGO_BIN_EXE_ntd"))
        .arg("--config")
        .arg(config)
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("watch[1].dir") && stderr.contains("must be outside state_dir"),
        "{stderr}"
    );
    assert!(!state.exists());
    assert!(!work.path().join("downloads").exists());
}

#[test]
fn invalid_proxy_override_fails_closed() {
    let work = tempfile::tempdir().unwrap();
    let state = work.path().join("state");
    fs::create_dir(&state).unwrap();
    // A proxy with only half a credential pair: the daemon must stop, not go direct.
    fs::write(
        state.join("ntd.json"),
        r#"{"proxy": {"kind": "socks5", "host": "proxy.example", "port": 1080,
            "username": "alice", "password": null}}"#,
    )
    .unwrap();
    let config = work.path().join("ntd.toml");
    fs::write(
        &config,
        format!(
            "state_dir = {:?}\ndownload_dir = {:?}\n[engine]\nenable_dht = false\nenable_lsd = false\n\
             enable_portmap = false\nenable_trackers = false\n",
            state,
            work.path().join("downloads")
        ),
    )
    .unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_ntd"))
        .arg("--config")
        .arg(config)
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("ntd: invalid proxy in ntd.json:"),
        "{stderr}"
    );
    assert!(!stderr.contains("alice"), "{stderr}");
}
