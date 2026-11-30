#![forbid(unsafe_code)]
#![allow(clippy::unwrap_used)]

use std::process::Command;

use nt_bencode::OwnedValue;

fn assert_terminal_text(output: &str) {
    assert!(
        output.chars().all(|ch| ch == '\n' || !ch.is_control()),
        "{output:?}"
    );
}

#[test]
fn magnet_info_escapes_display_name_trackers_and_web_seeds() {
    let output = Command::new(env!("CARGO_BIN_EXE_nt"))
        .args([
            "info",
            concat!(
                "magnet:?xt=urn:btih:0123456789012345678901234567890123456789",
                "&dn=%C3%A1r%1B%0D%07%0A",
                "&tr=https://tracker.example/%C2%9B",
                "&ws=https://seed.example/%7F",
            ),
        ])
        .output()
        .unwrap();
    assert!(output.status.success(), "{:?}", output.stderr);
    let stdout = String::from_utf8(output.stdout).unwrap();
    assert_terminal_text(&stdout);
    assert!(stdout.contains(r"name:         ár\u{1b}\r\u{7}\n"));
    assert!(stdout.contains(r"https://tracker.example/\u{9b}"));
    assert!(stdout.contains(r"https://seed.example/\u{7f}"));
}

#[test]
fn torrent_info_escapes_tracker_tiers() {
    let torrent = tempfile::NamedTempFile::new().unwrap();
    let bytes = OwnedValue::dict()
        .with(
            "announce-list",
            vec![OwnedValue::from(vec![
                OwnedValue::from("https://tracker.example/\u{1b}\r"),
                OwnedValue::from("https://other.example/\u{85}\u{7}"),
            ])],
        )
        .with(
            "info",
            OwnedValue::dict()
                .with("name", "ár")
                .with("piece length", 16_384_i64)
                .with("pieces", vec![0u8; 20])
                .with("length", 1_i64),
        )
        .to_bytes();
    std::fs::write(torrent.path(), bytes).unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_nt"))
        .arg("info")
        .arg(torrent.path())
        .output()
        .unwrap();
    assert!(output.status.success(), "{:?}", output.stderr);
    let stdout = String::from_utf8(output.stdout).unwrap();
    assert_terminal_text(&stdout);
    assert!(stdout.contains("name:         ár"));
    assert!(stdout.contains(r"https://tracker.example/\u{1b}\r https://other.example/\u{85}\u{7}"));
}

#[cfg(unix)]
#[test]
fn torrent_info_escapes_file_paths_in_errors() {
    let dir = tempfile::tempdir().unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_nt"))
        .arg("info")
        .arg(dir.path().join("missing\u{1b}.torrent"))
        .output()
        .unwrap();
    assert!(!output.status.success());
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert_terminal_text(&stderr);
    assert!(stderr.contains(r"missing\u{1b}.torrent"));
}
