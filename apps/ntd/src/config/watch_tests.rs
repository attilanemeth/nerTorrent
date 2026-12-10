use super::*;

fn parse(home: &Path, text: &str) -> Config {
    Config::parse(
        &format!("state_dir = '~/state'\ndownload_dir = '~/downloads'\n{text}"),
        Some(home),
    )
    .expect("config parses")
}

#[test]
fn watch_folders_parse_overrides_and_expand_tilde() {
    let temp = tempfile::tempdir().expect("temporary directory");
    let home = temp.path();
    let cfg = parse(
        home,
        r#"
[web]
allowed_dirs = ["~/remote"]

[[watch]]
dir = "~/first"

[[watch]]
dir = "~/second"
download_dir = "~/local"
start_paused = true
after_add = "delete"

[[watch]]
dir = "~/third"
start_paused = false
after_add = "rename"

[watch_options]
interval_secs = 12
"#,
    );
    cfg.validate(None).expect("valid watch settings");
    let folders: Vec<_> = cfg.watch.iter().map(WatchFolder::from).collect();
    assert_eq!(
        folders,
        [
            WatchFolder {
                dir: home.join("first"),
                download_dir: None,
                start_paused: None,
                after_add: AfterAdd::Rename,
            },
            WatchFolder {
                dir: home.join("second"),
                download_dir: Some(home.join("local")),
                start_paused: Some(true),
                after_add: AfterAdd::Delete,
            },
            WatchFolder {
                dir: home.join("third"),
                download_dir: None,
                start_paused: Some(false),
                after_add: AfterAdd::Rename,
            },
        ]
    );
    assert_eq!(cfg.watch_options.interval_secs, 12);
}

#[test]
fn rejects_missing_or_unknown_watch_fields_and_unknown_after_add() {
    for (text, message) in [
        ("[[watch]]", "missing field `dir`"),
        (
            "[[watch]]\ndir = '~/incoming'\nextra = true",
            "unknown field `extra`",
        ),
        (
            "[[watch]]\ndir = '~/incoming'\nafter_add = 'move'",
            "expected `rename` or `delete`",
        ),
        ("[watch_options]\nextra = true", "unknown field `extra`"),
    ] {
        let error = Config::parse(text, None).expect_err("invalid watch config");
        assert!(error.0.contains(message), "{error}");
    }
}

#[test]
fn watch_interval_must_be_between_one_and_3600_seconds() {
    let temp = tempfile::tempdir().expect("temporary directory");
    for interval in [0, 1, 3600, 3601] {
        let cfg = parse(
            temp.path(),
            &format!("[watch_options]\ninterval_secs = {interval}"),
        );
        if (1..=3600).contains(&interval) {
            cfg.validate(None).expect("valid interval");
        } else {
            let error = cfg.validate(None).expect_err("invalid interval");
            assert!(error.0.contains("watch_options.interval_secs"), "{error}");
        }
    }
    let error =
        Config::parse("[watch_options]\ninterval_secs = -1", None).expect_err("negative interval");
    assert!(error.0.contains("interval_secs"), "{error}");
}

#[test]
fn watch_paths_must_be_absolute_after_tilde_expansion() {
    let temp = tempfile::tempdir().expect("temporary directory");
    let home = temp.path();
    for (text, field) in [
        ("dir = 'relative'", "watch[1].dir"),
        (
            "dir = '~/incoming'\ndownload_dir = 'relative'",
            "watch[1].download_dir",
        ),
    ] {
        let cfg = parse(home, &format!("[[watch]]\n{text}"));
        let error = cfg.validate(None).expect_err("relative watch path");
        assert!(
            error
                .0
                .contains(&format!("{field} must be an absolute path")),
            "{error}"
        );
    }

    let cfg = Config::parse(
        &format!(
            "state_dir = {:?}\ndownload_dir = {:?}\n[[watch]]\ndir = '~/incoming'",
            home.join("state"),
            home.join("downloads")
        ),
        None,
    )
    .expect("parses without a home directory");
    let error = cfg.validate(None).expect_err("unexpanded tilde");
    assert!(
        error.0.contains("watch[1].dir must be an absolute path"),
        "{error}"
    );
    assert!(error.0.contains("'~' needs a home directory"), "{error}");
}

#[test]
fn disallows_watch_folders_in_the_state_directory() {
    let temp = tempfile::tempdir().expect("temporary directory");
    for path in ["~/state", "~/state/incoming", "~/missing/../state/incoming"] {
        let cfg = parse(temp.path(), &format!("[[watch]]\ndir = '{path}'"));
        let error = cfg
            .validate(None)
            .expect_err("watching the state directory");
        assert!(
            error.0.contains("watch[1].dir") && error.0.contains("must be outside state_dir"),
            "{error}"
        );
    }
    parse(temp.path(), "[[watch]]\ndir = '~/state/../state-next'")
        .validate(None)
        .expect("a sibling of state_dir is allowed");
}

#[test]
fn rejects_duplicate_watch_paths_and_limits_folder_count() {
    let temp = tempfile::tempdir().expect("temporary directory");
    let home = temp.path();
    let mut cfg = parse(
        home,
        "[[watch]]\ndir = '~/incoming'\n[[watch]]\ndir = '~/incoming/./'",
    );
    let error = cfg.validate(None).expect_err("duplicate watch directory");
    assert!(error.0.contains("duplicate watch[2].dir"), "{error}");

    cfg.watch = (0..MAX_FOLDERS)
        .map(|index| WatchFolderConfig {
            dir: home.join("incoming").join(index.to_string()),
            ..cfg.watch[0].clone()
        })
        .collect();
    cfg.validate(None).expect("maximum folder count is valid");
    cfg.watch.push(cfg.watch[0].clone());
    let error = cfg.validate(None).expect_err("too many watch directories");
    assert!(error.0.contains("at most 16 [[watch]] entries"), "{error}");
}

#[cfg(unix)]
#[test]
fn rejects_watch_aliases_of_state_and_other_watch_folders() {
    use std::os::unix::fs::symlink;

    let temp = tempfile::tempdir().expect("temporary directory");
    let home = temp.path();
    std::fs::create_dir(home.join("state")).expect("create state directory");
    symlink(home.join("state"), home.join("alias")).expect("alias the state directory");
    let mut cfg = parse(home, "[[watch]]\ndir = '~/alias/missing'");
    let error = cfg.validate(None).expect_err("alias under state_dir");
    assert!(error.0.contains("must be outside state_dir"), "{error}");

    let target = home.join("incoming");
    std::fs::create_dir(&target).expect("create watch directory");
    std::fs::remove_file(home.join("alias")).expect("unlink alias");
    symlink(&target, home.join("alias")).expect("alias the watch directory");
    cfg.watch[0].dir = home.join("alias");
    cfg.watch.push(WatchFolderConfig {
        dir: target,
        ..cfg.watch[0].clone()
    });
    let error = cfg
        .validate(None)
        .expect_err("duplicate directory via symlink");
    assert!(error.0.contains("duplicate watch[2].dir"), "{error}");
}
