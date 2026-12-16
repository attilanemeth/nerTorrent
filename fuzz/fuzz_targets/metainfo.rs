#![no_main]

use libfuzzer_sys::fuzz_target;
use nt_bencode::OwnedValue as V;
use nt_core::PieceIndex;
use nt_metainfo::{
    MAX_METAINFO_WARNINGS, MAX_SAMPLES, Metainfo, MetainfoWarning, check_content,
    path::is_sanitized_component, torrent_file_bytes,
};
use nt_webseed::url::TorrentPaths;

fuzz_target!(|data: &[u8]| {
    http_seeds_round_trip(data);
    let structured = file_attributes(data);
    for m in [
        Metainfo::from_bytes(data),
        Metainfo::from_info_bytes(data),
        Metainfo::from_info_bytes(&structured),
    ]
    .into_iter()
    .flatten()
    {
        let _ = TorrentPaths::from_metainfo(&m);
        let check = check_content(&m);
        assert!(check.samples.len() <= MAX_SAMPLES);
        assert!(check.samples.iter().all(|f| f.index < m.files.len()));
        // Geometry must be self-consistent for anything we accept.
        let n = m.num_pieces().min(64);
        for p in 0..n {
            let piece = PieceIndex(p);
            let sum: u64 = m
                .file_slices(piece)
                .map(|s| {
                    assert!(!m.files[s.file_index].is_symlink());
                    u64::from(s.len)
                })
                .sum();
            assert!(sum <= u64::from(m.piece_len(piece)));
        }
        let mut neutralized = 0;
        for f in &m.files {
            assert!(!f.path.is_empty());
            assert!(
                f.path
                    .iter()
                    .all(|c| !c.is_empty() && c != ".." && !c.contains(['/', '\\']))
            );
            if f.is_symlink() {
                assert_eq!(f.length, 0);
                assert!(f.pieces_root.is_none());
                if let Some(target) = &f.symlink_target {
                    assert!(!target.is_empty());
                    assert!(target.iter().all(|part| is_sanitized_component(part)));
                } else {
                    neutralized += 1;
                }
            } else {
                assert!(f.symlink_target.is_none());
            }
        }
        assert!(m.warnings().len() <= MAX_METAINFO_WARNINGS);
        assert_eq!(m.warnings().len() + m.dropped_warning_count(), neutralized);
        for warning in m.warnings() {
            if let MetainfoWarning::SymlinkNeutralized { file_index, .. } = warning {
                let file = &m.files[*file_index];
                assert!(file.is_symlink());
                assert!(file.symlink_target.is_none());
            }
        }
    }
});

fn http_seeds_round_trip(data: &[u8]) {
    let Some((&mode, data)) = data.split_first() else {
        return;
    };
    let data = &data[..data.len().min(16 * 1024)];
    let mut root = V::dict()
        .with(
            "info",
            V::dict()
                .with("length", 0)
                .with("name", "file")
                .with("piece length", 16_384)
                .with("pieces", b"".as_slice()),
        )
        .with("url-list", "http://example.test/file");
    match mode % 4 {
        0 => {}
        1 => root = root.with("httpseeds", data),
        2 => root = root.with("httpseeds", V::List(vec![V::Int(1), V::from(data)])),
        _ => {
            let items = data
                .split(|&byte| byte == 0)
                .take(2048)
                .map(V::from)
                .collect();
            root = root.with("httpseeds", V::List(items));
        }
    }
    let meta = Metainfo::from_bytes(&root.to_bytes()).expect("valid v1 metainfo");
    let bytes = torrent_file_bytes(&meta, &meta.trackers, &meta.url_list);
    let again = Metainfo::from_bytes(&bytes).expect("own output must parse");
    assert_eq!(again.http_seeds, meta.http_seeds);
    assert_eq!(again.url_list, meta.url_list);
    assert_eq!(again.info_hash, meta.info_hash);
}

fn file_attributes(data: &[u8]) -> Vec<u8> {
    // Keep the enclosing info valid while independently mutating each BEP 47 field.
    let mode = data.first().copied().unwrap_or_default();
    let data = data.get(1..).unwrap_or_default();
    let data = &data[..data.len().min(512)];
    let path = vec![V::from("nested"), V::from("target")];
    let mut file = V::dict().with("attr", if mode & 1 == 0 { b"l".as_slice() } else { data });
    let link = match (mode >> 1) & 3 {
        0 => V::List(path.clone()),
        1 => V::List(data.split(|&byte| byte == 0).map(V::from).collect()),
        2 => V::List(vec![V::Int(0)]),
        _ => V::from(data),
    };
    file = file.with("symlink path", link);
    if mode & 8 != 0 {
        file = file.with("length", i64::from(mode >> 6));
    }
    if mode & 16 != 0 {
        file = file.with("sha1", data);
    }
    let info = V::dict().with("name", "root").with("piece length", 16_384);
    let payload = V::dict().with("length", 1);
    if mode & 32 == 0 {
        info.with("pieces", vec![1; 20]).with(
            "files",
            vec![
                file.with("path", vec![V::from("link")]),
                payload.with("path", path),
            ],
        )
    } else {
        let link = V::dict().with("", file);
        let payload = V::dict().with("", payload.with("pieces root", vec![2; 32]));
        info.with("meta version", 2).with(
            "file tree",
            V::dict()
                .with("link", link)
                .with("nested", V::dict().with("target", payload)),
        )
    }
    .to_bytes()
}
