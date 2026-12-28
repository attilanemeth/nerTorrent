//! Handcrafted torrents and property tests for `Metainfo`.

mod bep47;
mod content_check;
mod storage_paths;

use nt_bencode::OwnedValue as V;
use nt_core::{BLOCK_SIZE, Id20, Id32, InfoHash, PieceIndex};
use proptest::prelude::*;
use sha1::Sha1;
use sha2::{Digest, Sha256};

use crate::merkle;
use crate::metainfo::{MAX_HTTP_SEED_URL_BYTES, MAX_WEB_SEEDS};
use crate::{
    FileSlice, MAX_PATH_DEPTH, MAX_PIECE_LENGTH, MAX_PIECES, Metainfo, MetainfoError,
    MetainfoLimits, ReadMetainfoError, replace_torrent_trackers, torrent_file_bytes,
};

const PL: u32 = BLOCK_SIZE;

#[test]
fn rewriting_trackers_preserves_other_metainfo_fields_and_raw_info() {
    // The info keys are deliberately out of order. Re-encoding them would change the hash.
    let input = b"d8:announce12:http://old/a13:announce-listll12:http://old/aee7:comment4:note9:announce!3:ext4:infod4:name1:x6:lengthi1e12:piece lengthi16384e6:pieces20:xxxxxxxxxxxxxxxxxxxxee";
    let original = Metainfo::from_bytes(input).expect("source torrent");
    for tiers in [
        vec![vec!["https://new.example/announce".to_owned()]],
        Vec::new(),
    ] {
        let bytes = replace_torrent_trackers(input, &tiers).expect("rewrite");
        let decoded = nt_bencode::decode(&bytes).expect("decodable export");
        let root = decoded.as_dict().expect("top-level dictionary");
        assert!(root.is_sorted());
        assert_eq!(root.get_str(b"announce!"), Some("ext"));
        assert_eq!(root.get_str(b"comment"), Some("note"));
        assert_eq!(
            root.get_str(b"announce"),
            tiers.first().map(|tier| tier[0].as_str())
        );
        assert_eq!(root.get_list(b"announce-list").is_some(), !tiers.is_empty());
        let saved = Metainfo::from_bytes(&bytes).expect("exported torrent");
        assert_eq!(saved.trackers, tiers);
        assert_eq!(saved.raw_info(), original.raw_info());
        assert_eq!(saved.info_hash, original.info_hash);
    }
}

fn pieces_for(total: u64, pl: u32) -> Vec<u8> {
    let n = total.div_ceil(u64::from(pl)) as usize;
    (0..n).flat_map(|i| [i as u8; 20]).collect()
}

fn v1_file(len: i64, path: &[&str], pad: bool) -> V {
    let mut d = V::dict()
        .with("length", len)
        .with("path", V::List(path.iter().map(|p| V::from(*p)).collect()));
    if pad {
        d = d.with("attr", "p");
    }
    d
}

fn v1_multi(name: &str, files: Vec<V>, total: u64, pl: u32) -> V {
    V::dict()
        .with("name", name)
        .with("piece length", i64::from(pl))
        .with("pieces", pieces_for(total, pl))
        .with("files", V::List(files))
}

fn wrap(info: V) -> Vec<u8> {
    V::dict()
        .with("announce", "http://t/a")
        .with("info", info)
        .to_bytes()
}

fn v2_leaf(len: i64, root: &Id32) -> V {
    let inner = V::dict()
        .with("length", len)
        .with("pieces root", root.0.to_vec());
    V::dict().with("", inner)
}

fn v2_info(name: &str, tree: V, pl: u32) -> V {
    V::dict()
        .with("name", name)
        .with("meta version", 2)
        .with("piece length", i64::from(pl))
        .with("file tree", tree)
}

/// Deterministic data and its (root, layer).
fn v2_file(len: usize, pl: u32) -> (Id32, Option<Vec<Id32>>) {
    let data: Vec<u8> = (0..len).map(|i| (i * 7 % 253) as u8).collect();
    let root = merkle::file_root(&merkle::leaf_hashes(&data));
    let layer =
        (len as u64 > u64::from(pl)).then(|| merkle::piece_layer_from_data(&data, pl).unwrap());
    (root, layer)
}

#[test]
fn export_v1_matches_previous_writer() {
    // The parser accepts unsorted info keys. Re-encoding them would change the infohash.
    let info = b"d4:name5:x.bin6:lengthi5e12:piece lengthi16384e6:pieces20:01234567890123456789e";
    let meta = Metainfo::from_info_bytes(info).unwrap();
    let shared = meta.raw_info_bytes();
    assert_eq!(shared.as_ref(), info);
    assert_eq!(shared.as_ptr(), meta.raw_info().as_ptr());
    assert_eq!(
        meta.piece_hash_v1(PieceIndex(0)),
        Some(b"01234567890123456789")
    );
    let expected_hash = InfoHash::V1("7b212a82bf3d190862ce409b0653716212f1bddc".parse().unwrap());
    assert_eq!(meta.info_hash, expected_hash);
    let trackers = [vec![], vec!["http://t/a".into()], vec!["udp://u:1".into()]];
    let url_list = ["http://ws/".into()];
    let expected = [
        b"d8:announce10:http://t/a13:announce-listllel10:http://t/ael9:udp://u:1ee4:info"
            .as_slice(),
        info,
        b"8:url-listl10:http://ws/ee",
    ]
    .concat();
    let bytes = torrent_file_bytes(&meta, &trackers, &url_list);
    assert_eq!(bytes, expected);
    let parsed = Metainfo::from_bytes(&bytes).unwrap();
    assert_eq!(parsed.raw_info(), info);
    assert_eq!(parsed.raw_info_bytes().as_ptr(), parsed.raw_info().as_ptr());
    assert_eq!(parsed.info_hash, meta.info_hash);
    assert_eq!(parsed.http_seeds, None);
}

#[test]
fn export_v2_and_hybrid_keep_http_seeds_and_verified_piece_layers() {
    let len_a = 2 * PL as usize;
    let len_b = PL as usize + 5;
    let (root_a, layer_a) = v2_file(len_a, PL);
    let (root_b, layer_b) = v2_file(len_b, PL);
    let (layer_a, layer_b) = (layer_a.unwrap(), layer_b.unwrap());
    let tree = V::dict()
        .with("a", v2_leaf(len_a as i64, &root_a))
        .with("b", v2_leaf(len_b as i64, &root_b));
    let files = vec![
        v1_file(len_a as i64, &["a"], false),
        v1_file(len_b as i64, &["b"], false),
    ];
    let trackers = [vec!["http://t/a".into()]];
    let url_list = ["http://ws/".into()];
    let layers = V::dict()
        .with(
            root_a.0.to_vec(),
            layer_a.iter().flat_map(|h| h.0).collect::<Vec<_>>(),
        )
        .with(
            root_b.0.to_vec(),
            layer_b.iter().flat_map(|h| h.0).collect::<Vec<_>>(),
        )
        .to_bytes();

    for info in [
        v2_info("root", tree.clone(), PL),
        hybrid_info(files, (len_a + len_b) as u64, tree, PL),
    ] {
        // Deliberately put an extension key out of order to check verbatim embedding.
        let info = [b"d1:z6:opaque".as_slice(), &info.to_bytes()[1..]].concat();
        let source = [
            b"d9:httpseedsl10:http://b/s11:https://a/se4:info".as_slice(),
            &info,
            b"12:piece layers",
            &layers,
            b"e",
        ]
        .concat();
        let meta = Metainfo::from_bytes(&source).unwrap();
        let seeds = ["http://b/s".to_owned(), "https://a/s".to_owned()];
        assert_eq!(meta.http_seeds.as_deref(), Some(seeds.as_slice()));
        assert!(meta.url_list.is_empty());
        let bytes = torrent_file_bytes(&meta, &trackers, &url_list);
        let expected = [
            b"d8:announce10:http://t/a13:announce-listll10:http://t/aee9:httpseedsl10:http://b/s11:https://a/se4:info"
                .as_slice(),
            &info,
            b"12:piece layers",
            &layers,
            b"8:url-listl10:http://ws/ee",
        ]
        .concat();
        assert_eq!(bytes, expected);

        let parsed = Metainfo::from_bytes(&bytes).unwrap();
        assert_eq!(parsed.raw_info(), info);
        assert_eq!(parsed.info_hash, meta.info_hash);
        assert_eq!(parsed.piece_layer(0), Some(layer_a.as_slice()));
        assert_eq!(parsed.piece_layer(1), Some(layer_b.as_slice()));
        assert_eq!(parsed.trackers, trackers);
        assert_eq!(parsed.url_list, url_list);
        assert_eq!(parsed.http_seeds, meta.http_seeds);
    }
}

#[test]
fn http_seeds_are_top_level_lists_with_bounded_urls() {
    let info = V::dict()
        .with("name", "a.bin")
        .with("length", 1)
        .with("piece length", i64::from(PL))
        .with("pieces", pieces_for(1, PL))
        .with("httpseeds", vec![V::from("http://ignored.test/")]);
    assert_eq!(
        Metainfo::from_info_bytes(&info.to_bytes())
            .unwrap()
            .http_seeds,
        None
    );
    let root = V::dict().with("info", info);
    let wrong_type = root
        .clone()
        .with("httpseeds", "http://ignored.test/")
        .to_bytes();
    assert_eq!(Metainfo::from_bytes(&wrong_type).unwrap().http_seeds, None);
    let empty = root
        .clone()
        .with("httpseeds", V::List(Vec::new()))
        .to_bytes();
    let meta = Metainfo::from_bytes(&empty).unwrap();
    assert_eq!(meta.http_seeds, Some(Vec::new()));
    assert_eq!(torrent_file_bytes(&meta, &[], &[]), empty);

    let max_len_url = format!(
        "https://a/{}",
        "x".repeat(MAX_HTTP_SEED_URL_BYTES - "https://a/".len())
    );
    let mut urls = vec![
        V::Int(1),
        V::from(format!("{max_len_url}x").as_str()),
        V::from(vec![0xff; MAX_HTTP_SEED_URL_BYTES]),
        V::from(max_len_url.as_str()),
        V::from(b"https://b/\xff".as_slice()),
    ];
    urls.extend(std::iter::repeat_n(V::from("http://c/"), MAX_WEB_SEEDS));
    urls.push(V::from("http://overflow.test/"));
    let data = root.with("httpseeds", urls).to_bytes();
    let meta = Metainfo::from_bytes(&data).unwrap();
    let seeds = meta.http_seeds.as_ref().unwrap();
    assert_eq!(seeds.len(), MAX_WEB_SEEDS);
    assert_eq!(seeds[0], max_len_url);
    assert_eq!(seeds[1], "https://b/\u{fffd}");
    assert!(seeds[2..].iter().all(|url| url == "http://c/"));
    let output = torrent_file_bytes(&meta, &[], &[]);
    assert_eq!(
        Metainfo::from_bytes(&output).unwrap().http_seeds,
        meta.http_seeds
    );
}

#[test]
fn torrent_reader_checks_the_limit_before_parsing() {
    let info = V::dict()
        .with("name", "a.bin")
        .with("length", 1)
        .with("piece length", i64::from(PL))
        .with("pieces", pieces_for(1, PL));
    let raw = wrap(info);
    let mut limits = MetainfoLimits::default();
    let limit = raw.len();
    limits.bencode.max_input_len = limit;

    let parsed = Metainfo::from_reader_with_limits(raw.as_slice(), limits).unwrap();
    assert_eq!(
        parsed.info_hash,
        Metainfo::from_bytes(&raw).unwrap().info_hash
    );
    assert_eq!(parsed.trackers, [["http://t/a"]]);

    let mut oversized = raw;
    oversized.extend_from_slice(b"trailing data");
    let mut reader = oversized.as_slice();
    assert!(matches!(
        Metainfo::from_reader_with_limits(&mut reader, limits),
        Err(ReadMetainfoError::TooLarge { limit: max }) if max == limit
    ));
    assert_eq!(reader, &oversized[limit + 1..]);
}

#[test]
fn single_file_v1() {
    let info = V::dict()
        .with("name", "a.bin")
        .with("length", 40_000)
        .with("piece length", i64::from(PL))
        .with("pieces", pieces_for(40_000, PL))
        .with("private", 1);
    let raw = V::dict()
        .with("announce", "http://x/a")
        .with(
            "announce-list",
            V::List(vec![
                V::List(vec!["http://t1/a".into(), "http://t2/a".into()]),
                V::List(vec!["udp://t3:1".into()]),
            ]),
        )
        .with("url-list", "http://ws/")
        .with("comment", "hi")
        .with("created by", "me")
        .with("creation date", 1_700_000_000)
        .with("info", info.clone())
        .to_bytes();
    let m = Metainfo::from_bytes(&raw).unwrap();
    assert_eq!(m.name, "a.bin");
    assert!(m.is_single_file() && m.private);
    assert_eq!(m.total_length, 40_000);
    assert_eq!(m.num_pieces(), 3);
    assert_eq!(m.piece_len(PieceIndex(0)), PL);
    assert_eq!(m.piece_len(PieceIndex(2)), 40_000 - 2 * PL);
    assert_eq!(m.piece_len(PieceIndex(3)), 0);
    assert_eq!(m.trackers.len(), 2);
    assert_eq!(m.trackers[0], ["http://t1/a", "http://t2/a"]);
    assert_eq!(m.url_list, ["http://ws/"]);
    assert_eq!(m.creation_date, Some(1_700_000_000));
    assert_eq!(m.piece_hashes_v1().unwrap().len(), 3);
    let InfoHash::V1(h) = m.info_hash else {
        panic!("v1 expected")
    };
    {
        use sha1::Digest;
        let want = sha1::Sha1::digest(info.to_bytes());
        assert_eq!(h.as_bytes().as_slice(), want.as_slice());
    }
    assert_eq!(m.raw_info(), info.to_bytes());
    // Bare info dict parses to the same identity.
    let b = Metainfo::from_info_bytes(&info.to_bytes()).unwrap();
    assert_eq!(b.info_hash, m.info_hash);
    assert!(b.trackers.is_empty());
}

#[test]
fn announce_fallback() {
    let m = Metainfo::from_bytes(&wrap(
        V::dict()
            .with("name", "x")
            .with("length", 1)
            .with("piece length", 16384)
            .with("pieces", pieces_for(1, PL)),
    ))
    .unwrap();
    assert_eq!(m.trackers, vec![vec!["http://t/a".to_owned()]]);
}

#[test]
fn multi_file_piece_spans_three_files() {
    // piece 0 = 16384 bytes: 5000 of a, 6000 of b, 5384 of c (c has 7000 bytes).
    let files = vec![
        v1_file(5000, &["a"], false),
        v1_file(6000, &["sub", "b"], false),
        v1_file(7000, &["c"], false),
    ];
    let m = Metainfo::from_bytes(&wrap(v1_multi("root", files, 18_000, PL))).unwrap();
    assert!(!m.is_single_file());
    assert_eq!(m.files[1].offset, 5000);
    assert_eq!(m.files[2].offset, 11_000);
    assert_eq!(m.num_pieces(), 2);
    let s0: Vec<_> = m.file_slices(PieceIndex(0)).collect();
    assert_eq!(
        s0,
        vec![
            FileSlice {
                file_index: 0,
                file_offset: 0,
                len: 5000,
                piece_offset: 0
            },
            FileSlice {
                file_index: 1,
                file_offset: 0,
                len: 6000,
                piece_offset: 5000
            },
            FileSlice {
                file_index: 2,
                file_offset: 0,
                len: 5384,
                piece_offset: 11_000
            },
        ]
    );
    let s1: Vec<_> = m.file_slices(PieceIndex(1)).collect();
    assert_eq!(
        s1,
        vec![FileSlice {
            file_index: 2,
            file_offset: 5384,
            len: 1616,
            piece_offset: 0
        }]
    );
    assert_eq!(m.file_slices(PieceIndex(2)).count(), 0);
}

#[test]
fn pad_and_empty_files() {
    let files = vec![
        v1_file(10_000, &["a"], false),
        v1_file(0, &["empty"], false),
        v1_file(6384, &[".pad", "6384"], true),
        v1_file(100, &["b"], false),
    ];
    let m = Metainfo::from_bytes(&wrap(v1_multi("r", files, 16_484, PL))).unwrap();
    assert!(m.files[2].pad);
    assert_eq!(m.content_length(), 10_100);
    assert_eq!(m.total_length, 16_484);
    let s: Vec<_> = m.file_slices(PieceIndex(0)).collect();
    assert_eq!(s.len(), 2); // `a` and the pad; the empty file is skipped
    assert_eq!(s[1].file_index, 2);
    assert!(m.files[s[1].file_index].pad);
    let s: Vec<_> = m.file_slices(PieceIndex(1)).collect();
    assert_eq!(
        s,
        vec![FileSlice {
            file_index: 3,
            file_offset: 0,
            len: 100,
            piece_offset: 0
        }]
    );
}

#[test]
fn hostile_paths() {
    let bad = |path: &[&str]| {
        let files = vec![v1_file(10, path, false)];
        Metainfo::from_bytes(&wrap(v1_multi("r", files, 10, PL)))
    };
    assert!(matches!(bad(&[".."]), Err(MetainfoError::Path(_))));
    assert!(matches!(bad(&["a", ""]), Err(MetainfoError::Path(_))));
    assert!(matches!(bad(&["a/b"]), Err(MetainfoError::Path(_))));
    assert!(matches!(bad(&["a\\..\\b"]), Err(MetainfoError::Path(_))));
    assert!(matches!(bad(&[]), Err(MetainfoError::Path(_))));
    let m = bad(&["C:", "NUL.txt"]).unwrap();
    assert_eq!(m.files[0].path, ["C_", "_NUL.txt"]);
    // bad name
    let info = V::dict()
        .with("name", "..")
        .with("length", 1)
        .with("piece length", 16384)
        .with("pieces", pieces_for(1, PL));
    assert!(matches!(
        Metainfo::from_bytes(&wrap(info)),
        Err(MetainfoError::Path(_))
    ));
    // duplicates
    let files = vec![v1_file(5, &["a"], false), v1_file(5, &["a"], false)];
    assert_eq!(
        Metainfo::from_bytes(&wrap(v1_multi("r", files, 10, PL))).unwrap_err(),
        MetainfoError::DuplicatePath
    );
    // depth
    let deep: Vec<&str> = vec!["d"; 40];
    assert!(matches!(bad(&deep), Err(MetainfoError::Limit(_))));
}

#[test]
fn v1_rejects_portable_output_path_conflicts() {
    for (left, right) in [
        (&["Readme"][..], &["README"][..]),
        (&["é"], &["e\u{301}"]),
        (&["Straße"], &["STRASSE"]),
        (&["path"], &["PATH", "child"]),
        (&["Folder", "one"], &["folder", "two"]),
        (&["COM¹.txt. "], &["_com¹.txt"]),
    ] {
        let files = vec![v1_file(5, left, false), v1_file(5, right, false)];
        let error = Metainfo::from_bytes(&wrap(v1_multi("r", files, 10, PL))).unwrap_err();
        let MetainfoError::PathConflict { first, second } = error else {
            panic!("expected conflicting paths for {left:?} and {right:?}, got {error:?}");
        };
        assert_ne!(first, second);
    }
}

#[test]
fn v2_rejects_normalized_file_directory_conflicts() {
    let leaf = || V::dict().with("", V::dict().with("length", 0));
    let tree = V::dict()
        .with("Readme", leaf())
        .with("README", V::dict().with("child", leaf()));
    let info = v2_info("root", tree, BLOCK_SIZE);
    assert!(matches!(
        Metainfo::from_info_bytes(&info.to_bytes()),
        Err(MetainfoError::PathConflict { .. })
    ));
}

#[test]
fn v1_single_file_layout_comes_from_info_fields() {
    let single = V::dict()
        .with("name", "album")
        .with("length", 5)
        .with("piece length", PL as i64)
        .with("pieces", pieces_for(5, PL));
    let multi = v1_multi("album", vec![v1_file(5, &["album"], false)], 5, PL);
    let single = Metainfo::from_info_bytes(&single.to_bytes()).unwrap();
    let multi = Metainfo::from_info_bytes(&multi.to_bytes()).unwrap();
    assert_eq!(single.files, multi.files);
    assert!(single.is_single_file());
    assert!(!multi.is_single_file());
}

#[test]
fn validation_errors() {
    let mk = |len: i64, pl: i64, pieces: Vec<u8>| {
        Metainfo::from_bytes(&wrap(
            V::dict()
                .with("name", "x")
                .with("length", len)
                .with("piece length", pl)
                .with("pieces", pieces),
        ))
    };
    assert!(mk(20_000, 16384, pieces_for(20_000, PL)).is_ok());
    assert_eq!(
        mk(20_000, 16384, vec![0; 20]).unwrap_err(),
        MetainfoError::PiecesLength
    );
    assert_eq!(
        mk(20_000, 16384, vec![0; 41]).unwrap_err(),
        MetainfoError::PiecesLength
    );
    assert_eq!(
        mk(-1, 16384, vec![]).unwrap_err(),
        MetainfoError::FileLength
    );
    assert!(matches!(
        mk(1, 0, vec![0; 20]),
        Err(MetainfoError::PieceLength(0))
    ));
    assert!(matches!(
        mk(1, 1 << 40, vec![0; 20]),
        Err(MetainfoError::PieceLength(_))
    ));
    // non-power-of-two is fine in v1
    assert!(mk(1000, 1000, pieces_for(1000, 1000)).is_ok());
    // zero-length torrent
    assert!(mk(0, 16384, vec![]).is_ok());
    assert!(matches!(
        Metainfo::from_bytes(b"de"),
        Err(MetainfoError::Field("info"))
    ));
    assert!(matches!(
        Metainfo::from_bytes(b"i1e"),
        Err(MetainfoError::Field(_))
    ));
    assert!(matches!(
        Metainfo::from_bytes(b"xx"),
        Err(MetainfoError::Bencode(_))
    ));
    assert_eq!(
        Metainfo::from_bytes(&wrap(
            V::dict().with("name", "x").with("piece length", 16384)
        ))
        .unwrap_err(),
        MetainfoError::NoMetadata
    );
}

#[test]
fn file_count_limits_for_both_torrent_versions() {
    let limits = MetainfoLimits {
        max_files: 2,
        ..MetainfoLimits::default()
    };
    for count in 1..=3 {
        let files = (0..count)
            .map(|i| v1_file(0, &[&i.to_string()], false))
            .collect();
        let v1 = v1_multi("root", files, 0, PL);
        let tree = (0..count).fold(V::dict(), |tree, i| {
            tree.with(i.to_string().as_str(), v2_leaf(0, &Id32::default()))
        });
        let v2 = v2_info("root", tree, PL);
        for info in [v1, v2] {
            let result = Metainfo::from_info_bytes_with_limits(&info.to_bytes(), limits);
            if count <= limits.max_files {
                assert_eq!(result.unwrap().files.len(), count);
            } else {
                assert_eq!(result.unwrap_err(), MetainfoError::Limit("file count"));
            }
        }
    }
}

#[test]
fn file_cap_stops_before_excess_entry() {
    for info in [
        b"d5:filesld6:lengthi0e4:pathl1:aeed!".as_slice(),
        b"d9:file treed1:ad0:d6:lengthi0eee1:bd0:d!",
    ] {
        let mut torrent = b"d4:info".to_vec();
        torrent.extend_from_slice(info);
        let limits = MetainfoLimits {
            max_files: 1,
            ..MetainfoLimits::default()
        };
        for result in [
            Metainfo::from_info_bytes_with_limits(info, limits),
            Metainfo::from_bytes_with_limits(&torrent, limits),
        ] {
            assert_eq!(result.unwrap_err(), MetainfoError::Limit("file count"));
        }
        assert!(matches!(
            Metainfo::from_info_bytes(info),
            Err(MetainfoError::Bencode(_))
        ));
    }
}

#[test]
fn file_tree_node_cap_stops_before_excess_node() {
    let limits = MetainfoLimits {
        max_file_tree_nodes: 2,
        ..MetainfoLimits::default()
    };
    let info = b"d9:file treed1:ade1:bd!";
    assert_eq!(
        Metainfo::from_info_bytes_with_limits(info, limits).unwrap_err(),
        MetainfoError::Limit("file tree nodes")
    );
}

#[test]
fn path_and_tree_depth_limits() {
    for depth in [MAX_PATH_DEPTH - 1, MAX_PATH_DEPTH, MAX_PATH_DEPTH + 1] {
        let v1 = v1_multi("root", vec![v1_file(0, &vec!["d"; depth], false)], 0, PL);
        let tree = (0..depth).fold(v2_leaf(0, &Id32::default()), |tree, _| {
            V::dict().with("d", tree)
        });
        for info in [v1, v2_info("root", tree, PL)] {
            let result = Metainfo::from_bytes(&wrap(info));
            if depth <= MAX_PATH_DEPTH {
                assert_eq!(result.unwrap().files[0].path.len(), depth);
            } else {
                assert_eq!(result.unwrap_err(), MetainfoError::Limit("path depth"));
            }
        }
    }
}

#[test]
fn tree_node_and_retained_path_budgets() {
    let tree = V::dict().with(
        "dir",
        V::dict()
            .with("a", v2_leaf(0, &Id32::default()))
            .with("b", v2_leaf(0, &Id32::default())),
    );
    let raw = wrap(v2_info("root", tree.clone(), PL));
    for (extra, expected) in [
        (0, Ok(())),
        (1, Ok(())),
        (2, Err(MetainfoError::Limit("file tree nodes"))),
    ] {
        let tree = (0..extra).fold(tree.clone(), |tree, i| {
            tree.with(format!("unused{i}").as_str(), V::dict())
        });
        let limits = MetainfoLimits {
            max_file_tree_nodes: 5,
            ..MetainfoLimits::default()
        };
        assert_eq!(
            Metainfo::from_bytes_with_limits(&wrap(v2_info("root", tree, PL)), limits).map(|_| ()),
            expected
        );
    }
    for name_bytes in [11, 12, 13] {
        // The shared "dir" contributes three bytes to each retained path.
        let limits = MetainfoLimits {
            max_name_bytes: name_bytes,
            ..MetainfoLimits::default()
        };
        let result = Metainfo::from_bytes_with_limits(&raw, limits);
        if name_bytes < 12 {
            assert_eq!(
                result.unwrap_err(),
                MetainfoError::Limit("total path bytes")
            );
        } else {
            assert_eq!(result.unwrap().files.len(), 2);
        }
    }
    for count in [3, 4, 5] {
        let limits = MetainfoLimits {
            max_path_components: count,
            ..MetainfoLimits::default()
        };
        let result = Metainfo::from_bytes_with_limits(&raw, limits);
        if count < 4 {
            assert_eq!(
                result.unwrap_err(),
                MetainfoError::Limit("total path components")
            );
        } else {
            assert_eq!(result.unwrap().files.len(), 2);
        }
    }
    for max_input_len in [raw.len() - 1, raw.len(), raw.len() + 1] {
        let mut limits = MetainfoLimits::default();
        limits.bencode.max_input_len = max_input_len;
        assert_eq!(
            Metainfo::from_bytes_with_limits(&raw, limits).is_ok(),
            raw.len() <= max_input_len
        );
    }
}

#[test]
fn tracker_and_web_seed_retention_caps() {
    use crate::metainfo::{MAX_TRACKERS, MAX_WEB_SEEDS};

    let info = v1_multi("root", vec![v1_file(0, &["x"], false)], 0, PL);
    for (trackers, seeds) in [
        (MAX_TRACKERS - 1, MAX_WEB_SEEDS - 1),
        (MAX_TRACKERS, MAX_WEB_SEEDS),
        (MAX_TRACKERS + 1, MAX_WEB_SEEDS + 1),
    ] {
        let first_tier = V::List(vec![V::from("udp://tracker"); trackers / 2]);
        let second_tier = V::List(vec![V::from("udp://other"); trackers.div_ceil(2)]);
        let raw = V::dict()
            .with("info", info.clone())
            .with("announce-list", V::List(vec![first_tier, second_tier]))
            .with("url-list", V::List(vec![V::from("http://seed"); seeds]))
            .to_bytes();
        let parsed = Metainfo::from_bytes(&raw).unwrap();
        assert_eq!(
            parsed.trackers.iter().map(Vec::len).sum::<usize>(),
            trackers.min(MAX_TRACKERS)
        );
        assert_eq!(parsed.url_list.len(), seeds.min(MAX_WEB_SEEDS));
    }
}

#[test]
fn tracker_urls_in_announce_list_are_filtered_before_the_count_limit() {
    use crate::metainfo::MAX_TRACKERS;

    let prefix = "https://tracker.example/announce?passkey=";
    let at_limit = format!("{prefix}{}", "x".repeat(4096 - prefix.len()));
    let too_long = format!("{at_limit}x");
    let short = "https://backup.example/announce";
    let info = v1_multi("root", vec![v1_file(0, &["x"], false)], 0, PL);
    let bytes = V::dict()
        .with("info", info)
        .with("announce", "https://fallback.example/announce")
        .with(
            "announce-list",
            V::List(vec![
                V::from(too_long.as_str()),
                V::from(at_limit.as_str()),
                V::List(vec![V::from(short); MAX_TRACKERS - 2]),
                V::List(vec![
                    V::from(too_long.as_str()),
                    V::from(short),
                    V::from("https://over-count.example/announce"),
                ]),
            ]),
        )
        .to_bytes();
    let parsed = Metainfo::from_bytes(&bytes).unwrap();
    assert_eq!(parsed.trackers.len(), 3);
    assert_eq!(parsed.trackers[0][0].len(), at_limit.len());
    assert_eq!(parsed.trackers[0], [at_limit]);
    assert_eq!(parsed.trackers[1], vec![short; MAX_TRACKERS - 2]);
    assert_eq!(parsed.trackers[2], [short]);
}

#[test]
fn tracker_urls_with_oversized_lossy_decoding_use_announce_fallback() {
    let fallback = "https://fallback.example/announce";
    let mut invalid_utf8 = b"https://tracker.example/announce?passkey=".to_vec();
    invalid_utf8.resize(4095, b'x');
    invalid_utf8.push(0xff); // One raw byte becomes three UTF-8 bytes.
    let bytes = V::dict()
        .with(
            "info",
            v1_multi("root", vec![v1_file(0, &["x"], false)], 0, PL),
        )
        .with("announce", fallback)
        .with(
            "announce-list",
            V::List(vec![V::List(vec![V::from(invalid_utf8.clone())])]),
        )
        .with("url-list", invalid_utf8.clone())
        .to_bytes();
    let parsed = Metainfo::from_bytes(&bytes).unwrap();
    assert_eq!(parsed.trackers[0][0].len(), fallback.len());
    assert_eq!(parsed.trackers, [[fallback]]);
    assert_eq!(parsed.url_list, [String::from_utf8_lossy(&invalid_utf8)]);
}

#[test]
fn tracker_urls_with_oversized_serialization_use_announce_fallback() {
    let fallback = "https://fallback.example/announce";
    let oversized = format!("https://tracker.example/{}", "é".repeat(1_000));
    let bytes = V::dict()
        .with(
            "info",
            v1_multi("root", vec![v1_file(0, &["x"], false)], 0, PL),
        )
        .with("announce", fallback)
        .with(
            "announce-list",
            V::List(vec![V::List(vec![V::from(oversized.as_str())])]),
        )
        .to_bytes();
    let parsed = Metainfo::from_bytes(&bytes).unwrap();
    assert_eq!(parsed.trackers, [[fallback]]);
}

#[test]
fn tracker_urls_in_announce_require_bounded_strict_utf8() {
    let prefix = "https://tracker.example/announce?passkey=";
    let at_limit = format!("{prefix}{}", "x".repeat(4096 - prefix.len()));
    let too_long = format!("{at_limit}x");
    let info = v1_multi("root", vec![v1_file(0, &["x"], false)], 0, PL);
    let trackers = |announce: &[u8]| {
        let bytes = V::dict()
            .with("info", info.clone())
            .with("announce", announce)
            .to_bytes();
        Metainfo::from_bytes(&bytes).unwrap().trackers
    };
    assert_eq!(trackers(at_limit.as_bytes()), [[at_limit.as_str()]]);
    assert!(trackers(too_long.as_bytes()).is_empty());
    assert!(trackers(b"https://tracker.example/announce?passkey=\xff").is_empty());
    let oversized_serialized = format!("https://tracker.example/{}", "é".repeat(1_000));
    assert!(trackers(oversized_serialized.as_bytes()).is_empty());
}

#[test]
fn piece_count_and_length_limits() {
    for length in [MAX_PIECE_LENGTH - 1, MAX_PIECE_LENGTH, MAX_PIECE_LENGTH + 1] {
        let raw = v1_multi("root", vec![v1_file(1, &["x"], false)], 1, length).to_bytes();
        assert_eq!(
            Metainfo::from_info_bytes(&raw).is_ok(),
            length <= MAX_PIECE_LENGTH
        );
    }
    let limits = MetainfoLimits {
        max_pieces: 2,
        ..MetainfoLimits::default()
    };
    for count in 1..=3 {
        let length = u64::from(PL) * count;
        let files = vec![v1_file(length as i64, &["x"], false)];
        let raw = v1_multi("root", files.clone(), length, PL).to_bytes();
        let result = Metainfo::from_info_bytes_with_limits(&raw, limits);
        if count == 3 {
            assert_eq!(result.unwrap_err(), MetainfoError::Limit("piece count"));
        } else {
            assert_eq!(u64::from(result.unwrap().num_pieces()), count);
        }
        for wrong in [count - 1, count + 1] {
            let raw = v1_multi("root", files.clone(), u64::from(PL) * wrong, PL).to_bytes();
            assert_eq!(
                Metainfo::from_info_bytes(&raw).unwrap_err(),
                MetainfoError::PiecesLength
            );
        }
    }
    for count in [MAX_PIECES - 1, MAX_PIECES, MAX_PIECES + 1] {
        // An absent layer never causes allocation based on this advertised size.
        let tree = V::dict().with(
            "x",
            v2_leaf(i64::from(PL) * i64::from(count), &Id32::default()),
        );
        let result = Metainfo::from_bytes(&wrap(v2_info("root", tree, PL)));
        if count <= MAX_PIECES {
            assert_eq!(result.unwrap().num_pieces(), count);
        } else {
            assert_eq!(result.unwrap_err(), MetainfoError::Limit("piece count"));
        }
    }
}

#[test]
fn piece_layer_byte_and_hash_count_limits() {
    let len = i64::from(PL) + 1;
    let (root, hashes) = v2_file(len as usize, PL);
    let hashes = hashes.unwrap();
    let tree = V::dict().with("x", v2_leaf(len, &root));
    let info = v2_info("root", tree, PL);
    let metainfo = |layers: V| {
        V::dict()
            .with("info", info.clone())
            .with("piece layers", layers)
            .to_bytes()
    };
    let layer = V::dict().with(
        root.as_bytes().as_slice(),
        hashes.iter().flat_map(|h| h.0).collect::<Vec<_>>(),
    );
    let encoded_len = layer.to_bytes().len();
    let raw = metainfo(layer);
    for max in [encoded_len - 1, encoded_len, encoded_len + 1] {
        let limits = MetainfoLimits {
            max_piece_layers_bytes: max,
            ..MetainfoLimits::default()
        };
        let result = Metainfo::from_bytes_with_limits(&raw, limits);
        if max < encoded_len {
            assert_eq!(
                result.unwrap_err(),
                MetainfoError::Limit("piece layers bytes")
            );
        } else {
            assert_eq!(result.unwrap().piece_layer(0), Some(hashes.as_slice()));
        }
    }
    for count in [hashes.len() - 1, hashes.len() + 1] {
        let raw = metainfo(V::dict().with(root.as_bytes().as_slice(), vec![0; count * Id32::LEN]));
        assert_eq!(
            Metainfo::from_bytes(&raw).unwrap_err(),
            MetainfoError::PieceLayer
        );
    }
    assert!(!merkle::verify_piece_layer(&hashes, 0, len as u64, &root));
}

#[test]
fn piece_layer_cap_stops_before_excess_entry() {
    let limits = MetainfoLimits {
        max_piece_layers_bytes: b"d1:a1:x".len(),
        ..MetainfoLimits::default()
    };
    let raw = b"d12:piece layersd1:a1:x!ee";
    assert_eq!(
        Metainfo::from_bytes_with_limits(raw, limits).unwrap_err(),
        MetainfoError::Limit("piece layers bytes")
    );
    assert!(matches!(
        Metainfo::from_bytes(raw),
        Err(MetainfoError::Bencode(_))
    ));
}

#[test]
fn huge_declared_lengths_do_not_allocate() {
    // Declares an enormous file; `pieces` can't possibly match.
    let info = V::dict()
        .with("name", "x")
        .with("length", i64::MAX)
        .with("piece length", 16384)
        .with("pieces", vec![0u8; 20]);
    assert_eq!(
        Metainfo::from_bytes(&wrap(info)).unwrap_err(),
        MetainfoError::PiecesLength
    );
    // Overflowing sum of files.
    let files = vec![
        v1_file(i64::MAX, &["a"], false),
        v1_file(i64::MAX, &["b"], false),
        v1_file(i64::MAX, &["c"], false),
    ];
    assert_eq!(
        Metainfo::from_bytes(&wrap(v1_multi("r", files, 1, PL))).unwrap_err(),
        MetainfoError::FileLength
    );
}

#[test]
fn v2_single_and_multi_file() {
    let pl = 2 * BLOCK_SIZE;
    let (r_small, l_small) = v2_file(1000, pl);
    let (r_big, l_big) = v2_file(pl as usize * 3 + 5, pl);
    assert!(l_small.is_none());
    let layer = l_big.unwrap();

    // single file
    let tree = V::dict().with("one.bin", v2_leaf(1000, &r_small));
    let raw = wrap(v2_info("one.bin", tree, pl));
    let m = Metainfo::from_bytes(&raw).unwrap();
    assert!(matches!(m.info_hash, InfoHash::V2(_)));
    assert!(m.piece_hashes_v1().is_none());
    assert!(m.piece_hash_v1(PieceIndex(0)).is_none());
    assert!(m.is_single_file());
    assert_eq!(m.num_pieces(), 1);
    assert_eq!(m.piece_len(PieceIndex(0)), 1000);
    assert_eq!(m.files[0].pieces_root, Some(r_small));
    assert!(m.piece_layer(0).is_none());

    // multi file, with layers in the outer dict
    let tree = V::dict()
        .with("big.bin", v2_leaf(i64::from(pl) * 3 + 5, &r_big))
        .with("d", V::dict().with("small", v2_leaf(1000, &r_small)))
        .with("empty", V::dict().with("", V::dict().with("length", 0)));
    let layer_bytes: Vec<u8> = layer.iter().flat_map(|h| h.0).collect();
    let raw = V::dict()
        .with("info", v2_info("root", tree, pl))
        .with(
            "piece layers",
            V::dict().with(r_big.0.to_vec(), layer_bytes),
        )
        .to_bytes();
    let m = Metainfo::from_bytes(&raw).unwrap();
    // BTreeMap order: big.bin, d/small, empty
    assert_eq!(m.files.len(), 3);
    assert_eq!(m.files[0].path, ["big.bin"]);
    assert_eq!(m.files[1].path, ["d", "small"]);
    assert_eq!(m.files[2].length, 0);
    assert_eq!(m.num_pieces(), 4 + 1);
    assert_eq!(m.files[1].offset, 4 * u64::from(pl));
    assert_eq!(m.piece_layer(0), Some(layer.as_slice()));
    let big = m.v2_file(0).unwrap();
    assert_eq!(big.piece_count(), 4);
    assert_eq!(big.pieces_root(), Some(r_big));
    assert_eq!(big.piece_layer(), m.piece_layer(0));
    let bare = Metainfo::from_info_bytes(m.raw_info()).unwrap();
    assert_eq!(bare.v2_file(0).unwrap().piece_layer(), None);
    assert!(m.piece_layer(1).is_none());
    assert_eq!(m.piece_len(PieceIndex(3)), 5);
    assert_eq!(m.piece_len(PieceIndex(4)), 1000);
    let s: Vec<_> = m.file_slices(PieceIndex(3)).collect();
    assert_eq!(
        s,
        vec![FileSlice {
            file_index: 0,
            file_offset: u64::from(pl) * 3,
            len: 5,
            piece_offset: 0
        }]
    );
    let s: Vec<_> = m.file_slices(PieceIndex(4)).collect();
    assert_eq!(s[0].file_index, 1);
    assert_eq!(m.content_length(), u64::from(pl) * 3 + 5 + 1000);

    // corrupt layer is rejected
    let mut bad = layer.clone();
    bad[1].0[0] ^= 1;
    let bad_bytes: Vec<u8> = bad.iter().flat_map(|h| h.0).collect();
    let tree = V::dict().with("big.bin", v2_leaf(i64::from(pl) * 3 + 5, &r_big));
    let raw = V::dict()
        .with("info", v2_info("big.bin", tree, pl))
        .with("piece layers", V::dict().with(r_big.0.to_vec(), bad_bytes))
        .to_bytes();
    assert_eq!(
        Metainfo::from_bytes(&raw).unwrap_err(),
        MetainfoError::PieceLayer
    );
}

#[test]
fn v2_validation() {
    let tree = || V::dict().with("a", v2_leaf(10, &Id32([1; 32])));
    assert!(matches!(
        Metainfo::from_bytes(&wrap(v2_info("a", tree(), 20_000))),
        Err(MetainfoError::PieceLength(_))
    ));
    assert!(matches!(
        Metainfo::from_bytes(&wrap(v2_info("a", tree(), 8192))),
        Err(MetainfoError::PieceLength(_))
    ));
    assert!(matches!(
        Metainfo::from_bytes(&wrap(v2_info("a", V::dict(), 16384))),
        Err(MetainfoError::NoFiles)
    ));
    let info = v2_info("a", tree(), 16384).with("meta version", 3);
    assert_eq!(
        Metainfo::from_bytes(&wrap(info)).unwrap_err(),
        MetainfoError::MetaVersion(3)
    );
    // leaf without pieces root
    let t = V::dict().with("a", V::dict().with("", V::dict().with("length", 5)));
    assert!(matches!(
        Metainfo::from_bytes(&wrap(v2_info("a", t, 16384))),
        Err(MetainfoError::Field("pieces root"))
    ));
    // traversal in tree
    let t = V::dict().with("..", v2_leaf(10, &Id32([1; 32])));
    assert!(matches!(
        Metainfo::from_bytes(&wrap(v2_info("a", t, 16384))),
        Err(MetainfoError::Path(_))
    ));
}

fn hybrid_info(v1_files: Vec<V>, v1_total: u64, tree: V, pl: u32) -> V {
    v1_multi("root", v1_files, v1_total, pl)
        .with("meta version", 2)
        .with("file tree", tree)
}

#[test]
fn hybrid_rejects_malformed_v1_pieces_before_exposing_hashes() {
    let files = vec![v1_file(i64::from(PL), &["a"], false)];
    let tree = V::dict().with("a", v2_leaf(i64::from(PL), &Id32([1; 32])));
    let info = hybrid_info(files, u64::from(PL), tree, PL);
    let hash = InfoHash::Hybrid {
        v1: Id20::default(),
        v2: Id32::default(),
    };
    for len in [0, 19, 21, 40] {
        let invalid = info.clone().with("pieces", vec![0u8; len]);
        let raw = bytes::Bytes::from(invalid.to_bytes());
        assert_eq!(
            Metainfo::from_verified_info_buffer(&raw, hash).unwrap_err(),
            MetainfoError::PiecesLength,
        );
        assert_eq!(
            Metainfo::from_bytes(&wrap(invalid)).unwrap_err(),
            MetainfoError::PiecesLength,
        );
    }
}

#[test]
fn verified_info_uses_supplied_full_hashes() {
    let v1 = Id20([1; 20]);
    let v2 = Id32([2; 32]);
    let files = vec![v1_file(0, &["a"], false)];
    let tree = V::dict().with("a", v2_leaf(0, &Id32::default()));
    for (info, hash, wrong_version) in [
        (
            v1_multi("root", files.clone(), 0, PL),
            InfoHash::V1(v1),
            InfoHash::V2(v2),
        ),
        (
            v2_info("root", tree.clone(), PL),
            InfoHash::V2(v2),
            InfoHash::V1(v1),
        ),
        (
            hybrid_info(files, 0, tree, PL),
            InfoHash::Hybrid { v1, v2 },
            InfoHash::V1(v1),
        ),
    ] {
        let raw = info.to_bytes();
        let normal = Metainfo::from_info_bytes(&raw).unwrap();
        let verified = Metainfo::from_verified_info_bytes(&raw, hash).unwrap();
        assert_ne!(normal.info_hash, hash);
        assert_eq!(verified.info_hash, hash);
        assert_eq!(verified.files, normal.files);
        assert_eq!(verified.raw_info(), raw);
        assert_eq!(
            Metainfo::from_verified_info_bytes(&raw, wrong_version).unwrap_err(),
            MetainfoError::InfoHashVersion
        );
        let limits = MetainfoLimits {
            max_files: 0,
            ..MetainfoLimits::default()
        };
        assert_eq!(
            Metainfo::from_verified_info_bytes_with_limits(&raw, hash, limits).unwrap_err(),
            MetainfoError::Limit("file count")
        );
    }
}

#[test]
fn hybrid() {
    let pl = BLOCK_SIZE;
    let (r_a, _) = v2_file(20_000, pl);
    let (r_b, _) = v2_file(100, pl);
    let tree = V::dict()
        .with("a", v2_leaf(20_000, &r_a))
        .with("b", v2_leaf(100, &r_b));
    let pad = 2 * 16384 - 20_000;
    let files = vec![
        v1_file(20_000, &["a"], false),
        v1_file(pad, &[".pad", "x"], true),
        v1_file(100, &["b"], false),
    ];
    let m = Metainfo::from_bytes(&wrap(hybrid_info(files, 32_868, tree.clone(), pl))).unwrap();
    assert!(matches!(m.info_hash, InfoHash::Hybrid { .. }));
    assert!(m.info_hash.v1().is_some() && m.info_hash.v2().is_some());
    assert_eq!(m.files[0].pieces_root, Some(r_a));
    assert_eq!(m.files[1].pieces_root, None);
    assert_eq!(m.files[2].pieces_root, Some(r_b));
    assert_eq!(m.num_pieces(), 3);

    // mismatching length
    let files = vec![v1_file(20_001, &["a"], false), v1_file(100, &["b"], false)];
    assert_eq!(
        Metainfo::from_bytes(&wrap(hybrid_info(files, 20_101, tree.clone(), pl))).unwrap_err(),
        MetainfoError::HybridMismatch
    );
    // extra v1 file
    let files = vec![
        v1_file(20_000, &["a"], false),
        v1_file(100, &["b"], false),
        v1_file(1, &["c"], false),
    ];
    assert_eq!(
        Metainfo::from_bytes(&wrap(hybrid_info(files, 20_101, tree, pl))).unwrap_err(),
        MetainfoError::HybridMismatch
    );
}

#[test]
fn hybrid_piece_alignment_matches_both_views() {
    let piece = i64::from(PL);
    let root = Id32::default();
    let tree = V::dict()
        .with("a", v2_leaf(1, &root))
        .with("b", v2_leaf(1, &root));
    let parse = |padding, trailing| {
        let mut files = vec![
            v1_file(1, &["a"], false),
            v1_file(padding, &[".pad", "a"], true),
            v1_file(1, &["b"], false),
        ];
        if trailing != 0 {
            files.push(v1_file(trailing, &[".pad", "b"], true));
        }
        let info = hybrid_info(files, (2 + padding + trailing) as u64, tree.clone(), PL);
        Metainfo::from_info_bytes(&info.to_bytes())
    };
    assert_eq!(parse(piece - 1, 0).unwrap().num_pieces(), 2);
    for (pad, trailing) in [(piece - 2, 0), (piece, 0), (piece - 1, piece)] {
        assert_eq!(
            parse(pad, trailing).unwrap_err(),
            MetainfoError::HybridMismatch
        );
    }
}

// ---- properties ----

fn arb_layout() -> impl Strategy<Value = (Vec<(u64, bool)>, u32)> {
    (
        proptest::collection::vec((0u64..50_000, any::<bool>()), 1..12),
        prop::sample::select(vec![1u32, 7, 1000, 16384, 32768]),
    )
}

proptest! {
    #[test]
    fn v1_and_hybrid_piece_hashes_borrow_exact_info_bytes(
        hashes in proptest::collection::vec(any::<[u8; Id20::LEN]>(), 0..129),
    ) {
        let total = hashes.len() as i64 * i64::from(PL);
        let files = vec![v1_file(total, &["a"], false)];
        let tree = V::dict().with("a", v2_leaf(total, &Id32([1; 32])));
        for (info, hybrid) in [
            (v1_multi("root", files.clone(), total as u64, PL), false),
            (hybrid_info(files, total as u64, tree, PL), true),
        ] {
            let info = info.with("pieces", hashes.as_flattened().to_vec());
            let raw = bytes::Bytes::from(info.to_bytes());
            let v1 = Id20(Sha1::digest(&raw).into());
            let expected_id = if hybrid {
                InfoHash::Hybrid { v1, v2: Id32(Sha256::digest(&raw).into()) }
            } else {
                InfoHash::V1(v1)
            };
            let parsed = Metainfo::from_bytes(&wrap(info)).unwrap();
            let verified = Metainfo::from_verified_info_buffer(&raw, expected_id).unwrap();
            prop_assert_eq!(verified.raw_info().as_ptr(), raw.as_ptr());
            let clone = parsed.clone();
            prop_assert_eq!(clone.raw_info().as_ptr(), parsed.raw_info().as_ptr());

            for meta in [&parsed, &clone, &verified] {
                prop_assert_eq!(meta.raw_info(), raw.as_ref());
                prop_assert_eq!(meta.info_hash, expected_id);
                let info = nt_bencode::decode(meta.raw_info()).unwrap();
                let pieces = info.as_dict().unwrap().get_bytes(b"pieces").unwrap();
                let view = meta.piece_hashes_v1().unwrap();
                prop_assert_eq!(view, hashes.as_slice());
                prop_assert_eq!(view.as_flattened().as_ptr(), pieces.as_ptr());
                for (i, expected) in hashes.iter().enumerate() {
                    prop_assert_eq!(meta.piece_hash_v1(PieceIndex(i as u32)), Some(expected));
                }
                prop_assert_eq!(meta.piece_hash_v1(PieceIndex(hashes.len() as u32)), None);
                prop_assert_eq!(meta.piece_hash_v1(PieceIndex(u32::MAX)), None);
            }
        }
    }

    #[test]
    fn torrent_reader_consumes_at_most_the_limit_and_one_byte(
        len in 0..2048usize,
        limit in 0..1024usize,
    ) {
        let raw = vec![0; len];
        let mut reader = raw.as_slice();
        let mut limits = MetainfoLimits::default();
        limits.bencode.max_input_len = limit;

        let result = Metainfo::from_reader_with_limits(&mut reader, limits);
        prop_assert_eq!(len - reader.len(), len.min(limit + 1));
        prop_assert_eq!(matches!(result, Err(ReadMetainfoError::TooLarge { .. })), len > limit);
    }

    #[test]
    fn slices_cover_every_byte_exactly_once((spec, pl) in arb_layout()) {
        let files: Vec<V> = spec
            .iter()
            .enumerate()
            .map(|(i, (len, pad))| v1_file(*len as i64, &["d", &format!("f{i}")], *pad && i > 0))
            .collect();
        let total: u64 = spec.iter().map(|s| s.0).sum();
        // keep piece counts reasonable for tiny piece lengths
        prop_assume!(total.div_ceil(u64::from(pl)) < 20_000);
        let m = Metainfo::from_bytes(&wrap(v1_multi("r", files, total, pl))).unwrap();
        let mut seen: Vec<Vec<(u64, u64)>> = vec![Vec::new(); m.files.len()];
        let mut sum_pieces = 0u64;
        for p in 0..m.num_pieces() {
            let piece = PieceIndex(p);
            let plen = m.piece_len(piece);
            sum_pieces += u64::from(plen);
            let mut next_off = 0u32;
            let mut sum = 0u32;
            for s in m.file_slices(piece) {
                prop_assert_eq!(s.piece_offset, next_off);
                prop_assert!(s.len > 0);
                next_off += s.len;
                sum += s.len;
                let f = &m.files[s.file_index];
                prop_assert!(s.file_offset + u64::from(s.len) <= f.length);
                prop_assert_eq!(
                    f.offset + s.file_offset,
                    m.piece_offset(piece) + u64::from(s.piece_offset)
                );
                seen[s.file_index].push((s.file_offset, s.file_offset + u64::from(s.len)));
            }
            prop_assert_eq!(sum, plen);
        }
        prop_assert_eq!(sum_pieces, total);
        for (i, ranges) in seen.iter_mut().enumerate() {
            ranges.sort_unstable();
            let mut pos = 0;
            for (a, b) in ranges.iter() {
                prop_assert_eq!(*a, pos);
                pos = *b;
            }
            prop_assert_eq!(pos, m.files[i].length);
        }
    }

    #[test]
    fn v2_slices_cover_files(lens in proptest::collection::vec(0u64..200_000, 1..8), shift in 0u32..2) {
        let pl = BLOCK_SIZE << shift;
        let mut tree = V::dict();
        for (i, len) in lens.iter().enumerate() {
            let leaf = if *len == 0 {
                V::dict().with("", V::dict().with("length", 0))
            } else {
                v2_leaf(*len as i64, &Id32([i as u8 + 1; 32]))
            };
            tree = tree.with(format!("f{i}"), leaf);
        }
        let m = Metainfo::from_bytes(&wrap(v2_info("r", tree, pl))).unwrap();
        let mut per_file = vec![0u64; m.files.len()];
        for p in 0..m.num_pieces() {
            let mut sum = 0;
            for s in m.file_slices(PieceIndex(p)) {
                per_file[s.file_index] += u64::from(s.len);
                sum += s.len;
            }
            prop_assert_eq!(sum, m.piece_len(PieceIndex(p)));
        }
        for (f, got) in m.files.iter().zip(per_file) {
            prop_assert_eq!(f.length, got);
        }
    }

    #[test]
    fn from_bytes_never_panics(data in proptest::collection::vec(any::<u8>(), 0..512)) {
        let _ = Metainfo::from_bytes(&data);
        let _ = Metainfo::from_info_bytes(&data);
    }

    #[test]
    fn mutated_torrent_never_panics(pos in 0usize..400, byte in any::<u8>()) {
        let files = vec![v1_file(5000, &["a"], false), v1_file(6000, &["b"], false)];
        let mut raw = wrap(v1_multi("root", files, 11_000, PL));
        let i = pos % raw.len();
        raw[i] = byte;
        let _ = Metainfo::from_bytes(&raw);
    }
}

#[test]
fn v2_file_tree_paths_preserve_raw_keys_and_hybrid_file_indices() {
    let root = merkle::sha256(b"x");
    let tree = V::dict().with("a", v2_leaf(1, &root)).with(
        "dir",
        V::dict().with(vec![0xff, b'?'], v2_leaf(0, &Id32::default())),
    );
    let v1_files = vec![
        v1_file(1, &["a"], false),
        v1_file(i64::from(PL - 1), &[".pad", "one"], true),
        v1_file(0, &["dir", "�_"], false),
    ];
    let m = Metainfo::from_bytes(&wrap(hybrid_info(v1_files, u64::from(PL), tree, PL))).unwrap();

    assert_eq!(m.v2_file_index(&[b"a"]), Some(0));
    assert_eq!(m.v2_file_index(&[b"dir", &[0xff, b'?']]), Some(2));
    assert_eq!(m.v2_file_index(&[b"dir", "�_".as_bytes()]), None);
    assert_eq!(m.v2_file_index(&[b".pad", b"one"]), None);
    assert_eq!(
        m.v2_file_tree_path(2).unwrap().collect::<Vec<_>>(),
        [&b"dir"[..], &[0xff, b'?']]
    );
    assert!(m.v2_file_tree_path(1).is_none());
    assert!(m.v2_file(1).is_none());
    let one = m.v2_file(0).unwrap();
    assert_eq!(one.piece_length(), PL);
    assert_eq!(one.piece_count(), 1);
    assert_eq!(one.pieces_root(), Some(root));
    assert_eq!(one.piece_layer(), None);

    let empty = m.v2_file(2).unwrap();
    assert_eq!(empty.piece_count(), 0);
    assert_eq!(empty.pieces_root(), None);
}

#[test]
fn v2_path_lookup_follows_parser_indices_when_tree_keys_are_unsorted() {
    let raw = b"d9:file treed1:zd0:d6:lengthi0eee1:ad0:d6:lengthi0eeee12:meta versioni2e4:name4:root12:piece lengthi16384ee";
    let m = Metainfo::from_info_bytes(raw).unwrap();
    assert_eq!(m.v2_file_index(&[b"z"]), Some(0));
    assert_eq!(m.v2_file_index(&[b"a"]), Some(1));
    assert_eq!(m.v2_file_tree_path(0).unwrap().next(), Some(&b"z"[..]));
}
