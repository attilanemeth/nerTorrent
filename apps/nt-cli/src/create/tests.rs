#![allow(clippy::unwrap_used)]

use nt_session::{Session, SessionConfig, TorrentState};

use super::*;

/// `<tmp>/data` with several files, an empty one and a nested directory.
fn make_tree(root: &Path) -> PathBuf {
    let data = root.join("data");
    std::fs::create_dir_all(data.join("sub/deep")).unwrap();
    let fill = |len: usize, seed: u8| -> Vec<u8> {
        (0..len)
            .map(|i| (i as u8).wrapping_mul(31).wrapping_add(seed))
            .collect()
    };
    std::fs::write(data.join("a.bin"), fill(100_000, 1)).unwrap();
    std::fs::write(data.join("empty.txt"), b"").unwrap();
    std::fs::write(data.join("sub/c.txt"), b"hello").unwrap();
    std::fs::write(data.join("sub/deep/b.bin"), fill(70_001, 7)).unwrap();
    data
}

fn args(data: &Path, out: &Path) -> Args {
    Args {
        path: data.to_owned(),
        output: Some(out.to_owned()),
        piece_size: Some(32 * 1024),
        no_date: true,
        ..Args::default()
    }
}

/// Re-checks the data on disk against the torrent with a real session.
async fn pieces_ok(meta: Metainfo, parent: &Path) -> (u32, u32) {
    let session = Session::new(SessionConfig {
        listen_addr: None,
        enable_trackers: false,
        enable_dht: false,
        enable_portmap: false,
        utp: nt_session::UtpPolicy::Disabled,
        queue: nt_session::queue::QueueConfig::unlimited(),
        ..SessionConfig::default()
    })
    .await
    .unwrap();
    let mut h = session.add_torrent(meta, parent).unwrap();
    while h.stats().state == TorrentState::Checking {
        if !h.changed().await {
            break;
        }
    }
    let st = h.stats();
    h.shutdown().await;
    (st.pieces_have, st.pieces_total)
}

async fn roundtrip(flag: &str) {
    let dir = tempfile::tempdir().unwrap();
    let data = make_tree(dir.path());
    let out = dir.path().join("out.torrent");
    let mut a = args(&data, &out);
    a.trackers = vec!["http://t1.example/a".into(), "udp://t2.example:80".into()];
    a.web_seeds = vec!["http://seed.example/files/".into()];
    a.private = true;
    a.comment = Some("hi".into());
    match flag {
        "v1" => a.v1 = true,
        "v2" => a.v2 = true,
        _ => a.hybrid = true,
    }
    let created = execute(&a, &CancellationToken::default(), |_| {}).unwrap();
    let m = Metainfo::from_bytes(&std::fs::read(&out).unwrap()).unwrap();
    assert_eq!(m.info_hash, created.meta.info_hash);
    assert_eq!(m.name, "data");
    assert_eq!(m.piece_length, 32 * 1024);
    assert!(m.private);
    assert_eq!(m.comment.as_deref(), Some("hi"));
    assert_eq!(m.creation_date, None);
    assert!(m.created_by.as_deref().unwrap().starts_with("nertorrent "));
    assert_eq!(
        m.trackers,
        vec![
            vec!["http://t1.example/a".to_owned()],
            vec!["udp://t2.example:80".to_owned()]
        ]
    );
    assert_eq!(m.url_list, vec!["http://seed.example/files/".to_owned()]);
    assert_eq!(m.info_hash.v1().is_some(), flag != "v2");
    assert_eq!(m.info_hash.v2().is_some(), flag != "v1");
    let real: Vec<_> = m.files.iter().filter(|f| !f.pad).collect();
    assert_eq!(real.len(), 4);
    assert!(
        real.iter()
            .any(|f| f.length == 0 && f.path == ["empty.txt"])
    );
    assert!(real.iter().any(|f| f.path == ["sub", "deep", "b.bin"]));
    assert!(created.magnet.starts_with("magnet:?xt=urn:bt"));
    assert!(created.magnet.contains("tr=http"));
    assert_eq!(
        Magnet::parse(&created.magnet).unwrap().info_hash,
        m.info_hash
    );
    if flag == "v2" {
        // The session cannot download v2-only torrents yet: check every file's merkle root.
        for f in &real {
            let mut p = data.clone();
            p.extend(&f.path);
            let bytes = std::fs::read(&p).unwrap();
            if bytes.is_empty() {
                assert_eq!(f.pieces_root, None);
            } else {
                let root =
                    nt_metainfo::merkle::file_root(&nt_metainfo::merkle::leaf_hashes(&bytes));
                assert_eq!(f.pieces_root, Some(root), "{:?}", f.path);
            }
        }
    } else {
        let (have, total) = pieces_ok(m, dir.path()).await;
        assert!(total > 0);
        assert_eq!(have, total, "all pieces of the {flag} torrent verify");
    }
}

#[tokio::test]
async fn creates_v1_that_verifies() {
    roundtrip("v1").await;
}

#[tokio::test]
async fn creates_v2_that_verifies() {
    roundtrip("v2").await;
}

#[tokio::test]
async fn creates_hybrid_that_verifies() {
    roundtrip("hybrid").await;
}

#[test]
fn default_format_is_hybrid_with_auto_piece_size() {
    let dir = tempfile::tempdir().unwrap();
    let data = make_tree(dir.path());
    let mut a = args(&data, &dir.path().join("o.torrent"));
    a.piece_size = None;
    let c = execute(&a, &CancellationToken::default(), |_| {}).unwrap();
    assert!(c.meta.info_hash.v1().is_some() && c.meta.info_hash.v2().is_some());
    assert_eq!(c.meta.piece_length, 16 * 1024);
}

#[test]
fn refuses_to_overwrite_without_force() {
    let dir = tempfile::tempdir().unwrap();
    let data = make_tree(dir.path());
    let out = dir.path().join("o.torrent");
    std::fs::write(&out, b"keep").unwrap();
    let mut a = args(&data, &out);
    let err = execute(&a, &CancellationToken::default(), |_| {}).unwrap_err();
    assert!(matches!(err, CreateError::Failed(m) if m.contains("--force")));
    assert_eq!(std::fs::read(&out).unwrap(), b"keep");
    a.force = true;
    execute(&a, &CancellationToken::default(), |_| {}).unwrap();
    assert!(Metainfo::from_bytes(&std::fs::read(&out).unwrap()).is_ok());
    assert!(!dir.path().join("o.torrent.part").exists());
}

#[test]
fn cancel_from_progress_leaves_no_output() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("big");
    std::fs::create_dir_all(&data).unwrap();
    std::fs::write(data.join("f.bin"), vec![9u8; 4 << 20]).unwrap();
    let out = dir.path().join("o.torrent");
    let mut a = args(&data, &out);
    a.piece_size = Some(16 * 1024);
    let cancel = CancellationToken::default();
    let err = execute(&a, &cancel, |p| {
        if p.bytes_hashed > 0 {
            cancel.cancel();
        }
    })
    .unwrap_err();
    assert!(matches!(err, CreateError::Cancelled));
    assert!(!out.exists());
    assert!(!dir.path().join("o.torrent.part").exists());
}

#[test]
fn piece_size_parsing() {
    assert_eq!(parse_piece_size("16384"), Ok(16384));
    assert_eq!(parse_piece_size("16K"), Ok(16 * 1024));
    assert_eq!(parse_piece_size("256KiB"), Ok(256 * 1024));
    assert_eq!(parse_piece_size("4m"), Ok(4 << 20));
    assert_eq!(parse_piece_size("4MiB"), Ok(4 << 20));
    for bad in [
        "8K",
        "20000",
        "3M",
        "0",
        "",
        "K",
        "4G",
        "1x",
        "512M",
        "99999999999",
    ] {
        assert!(parse_piece_size(bad).is_err(), "{bad}");
    }
}

#[test]
fn huge_piece_size_reports_too_large() {
    let e = parse_piece_size("99999999999999999999M").unwrap_err();
    assert!(e.contains("too large"), "{e}");
}

#[test]
fn force_refuses_existing_output_inside_input() {
    let dir = tempfile::tempdir().unwrap();
    let data = make_tree(dir.path());
    let out = data.join("o.torrent");
    let mut a = args(&data, &out);
    execute(&a, &CancellationToken::default(), |_| {}).unwrap();
    let first = std::fs::read(&out).unwrap();
    a.force = true;
    let err = execute(&a, &CancellationToken::default(), |_| {}).unwrap_err();
    assert!(matches!(err, CreateError::Failed(m) if m.contains("inside the input")));
    assert_eq!(std::fs::read(&out).unwrap(), first);
}

#[cfg(unix)]
#[test]
fn top_level_symlink_input_is_followed() {
    let dir = tempfile::tempdir().unwrap();
    let data = make_tree(dir.path());
    let link = dir.path().join("link");
    std::os::unix::fs::symlink(&data, &link).unwrap();
    let out = dir.path().join("o.torrent");
    let c = execute(&args(&link, &out), &CancellationToken::default(), |_| {}).unwrap();
    assert!(c.meta.total_length > 0);
}
