#![cfg(unix)]
#![allow(clippy::unwrap_used)]

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::process::{Command, Output};

struct Installer {
    root: tempfile::TempDir,
}

impl Installer {
    fn new(group: bool, user: bool) -> Self {
        let root = tempfile::tempdir().unwrap();
        let bin = root.path().join("bin");
        fs::create_dir(&bin).unwrap();
        // Mock account administration so the real postinst can run without root.
        // Existing records deliberately use IDs outside the usual system range.
        let mock = r#"#!/bin/sh
set -e
command=${0##*/}
case "$command" in
    getent)
        if [ ! -f "$FIXTURE/$1" ]; then exit 2; fi
        case "$1" in
            group) printf 'ntd:x:2000:\n' ;;
            passwd) printf 'ntd:x:2000:2000::/srv/ntd:/bin/false\n' ;;
        esac
        ;;
    addgroup|adduser)
        printf '%s\n' "$command" >> "$FIXTURE/calls"
        if [ "$FAIL" = "$command" ]; then exit 13; fi
        case "$command" in
            addgroup) : > "$FIXTURE/group" ;;
            adduser) : > "$FIXTURE/passwd" ;;
        esac
        ;;
    chown|chmod) ;;
    *) exit 99 ;;
esac
"#;
        for name in ["getent", "addgroup", "adduser", "chown", "chmod"] {
            let path = bin.join(name);
            fs::write(&path, mock).unwrap();
            fs::set_permissions(path, fs::Permissions::from_mode(0o755)).unwrap();
        }
        for (exists, name) in [(group, "group"), (user, "passwd")] {
            if exists {
                fs::write(root.path().join(name), "").unwrap();
            }
        }
        fs::write(root.path().join("calls"), "").unwrap();
        // Redirect only the payload paths; exercise the installed script's control flow.
        let script = include_str!("../packaging/debian/postinst")
            .replace("/var/lib/ntd", root.path().join("state").to_str().unwrap());
        fs::write(root.path().join("postinst"), script).unwrap();
        Self { root }
    }

    fn run(&self, fail: &str) -> Output {
        Command::new("/bin/sh")
            .arg(self.root.path().join("postinst"))
            .arg("configure")
            .env("FIXTURE", self.root.path())
            .env("FAIL", fail)
            .env(
                "PATH",
                format!("{}:/usr/bin:/bin", self.root.path().join("bin").display()),
            )
            .output()
            .unwrap()
    }

    fn calls(&self) -> String {
        fs::read_to_string(self.root.path().join("calls")).unwrap()
    }
}

#[test]
fn install_and_upgrade_create_only_missing_identities() {
    for (group, user, expected) in [
        (false, false, "addgroup\nadduser\n"),
        (true, false, "adduser\n"),
        (false, true, "addgroup\n"),
        (true, true, ""),
    ] {
        let installer = Installer::new(group, user);
        for _ in 0..2 {
            let output = installer.run("");
            assert!(
                output.status.success(),
                "{}",
                String::from_utf8_lossy(&output.stderr)
            );
            assert_eq!(installer.calls(), expected);
            assert!(installer.root.path().join("state/downloads").is_dir());
        }
    }
}

#[test]
fn account_creation_failures_stop_configuration() {
    for fail in ["addgroup", "adduser"] {
        let installer = Installer::new(false, false);
        let output = installer.run(fail);
        assert_eq!(output.status.code(), Some(13));
        assert!(!installer.root.path().join("state").exists());
        assert_eq!(
            installer.calls(),
            if fail == "addgroup" {
                "addgroup\n"
            } else {
                "addgroup\nadduser\n"
            }
        );
    }
}
