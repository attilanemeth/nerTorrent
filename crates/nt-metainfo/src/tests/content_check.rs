//! Fixture corpus and property tests for the content check.

use proptest::prelude::*;

use crate::content_check::{all_findings, sort_key};
use crate::{
    ContentCheck, ContentFile, ContentProfile, ContentRisk, MAX_FILES, MAX_SAMPLES, Metainfo,
    Reason, ReasonSet, check_content, check_files,
};
use nt_bencode::OwnedValue as V;

const MB: u64 = 1_000_000;

fn paths(list: &[(&str, u64)]) -> Vec<(Vec<String>, u64)> {
    list.iter()
        .map(|(p, n)| (p.split('/').map(str::to_owned).collect(), *n))
        .collect()
}

fn check(name: &str, list: &[(&str, u64)]) -> ContentCheck {
    let owned = paths(list);
    check_files(
        name,
        owned
            .iter()
            .enumerate()
            .map(|(i, (p, n))| ContentFile::new(i, p, *n)),
    )
}

fn set(reasons: &[Reason]) -> ReasonSet {
    let mut s = ReasonSet::EMPTY;
    for r in reasons {
        s.insert(*r);
    }
    s
}

#[track_caller]
fn expect(
    name: &str,
    list: &[(&str, u64)],
    risk: ContentRisk,
    profile: ContentProfile,
    reasons: &[Reason],
) -> ContentCheck {
    let c = check(name, list);
    assert_eq!(c.risk, risk, "{c:?}");
    assert_eq!(c.profile, profile, "{c:?}");
    assert_eq!(c.reasons, set(reasons), "{c:?}");
    c
}

use ContentProfile as P;
use ContentRisk as R;
use Reason as Why;

#[test]
fn movie_with_exe_is_danger() {
    let c = expect(
        "Movie.2023.1080p",
        &[("Movie.mkv", 4000 * MB), ("run.exe", 2 * MB)],
        R::Danger,
        P::Media,
        &[Why::ProgramInMedia],
    );
    assert_eq!(c.flagged_files, 1);
    assert_eq!(c.samples[0].index, 1);
}

#[test]
fn installer_next_to_media_is_danger() {
    for exe in ["Codec/setup.exe", "Extras/Media Player.exe", "INSTALL.EXE"] {
        expect(
            "Movie",
            &[("Movie.mkv", 4000 * MB), (exe, 2 * MB)],
            R::Danger,
            P::Media,
            &[Why::InstallerNextToMedia],
        );
    }
}

#[test]
fn double_extension_is_danger() {
    for bad in [
        "movie.mkv.exe",
        "movie.mp4        .exe",
        "movie.MP4.EXE",
        "doc.pdf.scr",
        "movie.avi.lnk",
        "movie.mkv.exe.",
        "movie.mkv.exe  ",
        "notes.txt.js",
    ] {
        let c = expect(
            "Movie",
            &[("Movie.mkv", 4000 * MB), (bad, MB)],
            R::Danger,
            P::Media,
            &[Why::DoubleExtension],
        );
        assert_eq!(c.samples[0].index, 1, "{bad}");
    }
    // Also in a software torrent.
    expect(
        "Tool",
        &[("tool.exe", 50 * MB), ("manual.pdf.exe", MB)],
        R::Danger,
        P::Software,
        &[Why::DoubleExtension],
    );
}

#[test]
fn spoofed_names_are_danger() {
    for ch in [
        '\u{202E}', '\u{202A}', '\u{2066}', '\u{2069}', '\u{200E}', '\u{061C}', '\u{200B}',
        '\u{200D}', '\u{FEFF}',
    ] {
        // Program name: every group triggers.
        let name = format!("movie{ch}vkm.exe");
        let owned = [(vec!["Movie.mkv".to_owned()], 4000 * MB), (vec![name], MB)];
        let c = check_files(
            "Movie",
            owned
                .iter()
                .enumerate()
                .map(|(i, (p, n))| ContentFile::new(i, p, *n)),
        );
        assert_eq!(c.risk, R::Danger, "{ch:?}");
        assert!(c.reasons.contains(Why::SpoofedName));
        assert_eq!(c.samples[0].index, 1);
    }
    // Bidi control in a directory component of a non-program file.
    let c = check("Movie", &[("a\u{202E}b/movie.mkv", MB)]);
    assert_eq!(c.reasons, set(&[Why::SpoofedName]));
    assert_eq!(c.risk, R::Danger);
    // RTL override in a .mkv name with no program kind.
    expect(
        "Movie",
        &[("movie\u{202E}vkm.mkv", 4000 * MB)],
        R::Danger,
        P::Media,
        &[Why::SpoofedName],
    );
}

#[test]
fn invisible_marks_only_flag_runnable_files() {
    // Persian name with ZWNJ in a media torrent.
    expect(
        "Film",
        &[(
            "\u{0641}\u{06CC}\u{0644}\u{0645}\u{200C}\u{0647}.mkv",
            4000 * MB,
        )],
        R::None,
        P::Media,
        &[],
    );
    // Folder and torrent names with marks do not flag anything.
    expect(
        "Mo\u{200D}vie",
        &[("a\u{200C}b/movie.mkv", MB)],
        R::None,
        P::Media,
        &[],
    );
    // ZWNJ inside an .exe name in a software torrent.
    expect(
        "Tool",
        &[("tool\u{200C}.exe", 50 * MB)],
        R::Danger,
        P::Software,
        &[Why::SpoofedName],
    );
}

#[test]
fn url_shortcut_is_caution_and_com_is_not_a_program() {
    let mut game: Vec<(String, u64)> =
        vec![("setup.exe".into(), 2 * MB), ("Visit site.url".into(), 100)];
    for i in 0..5 {
        game.push((format!("data/fg-{i:02}.bin"), 900 * MB));
    }
    let l: Vec<(&str, u64)> = game.iter().map(|(p, n)| (p.as_str(), *n)).collect();
    let c = expect("Game Repack", &l, R::Caution, P::Other, &[Why::Shortcut]);
    assert_eq!(c.samples[0].index, 1);
    expect(
        "Movie",
        &[("Movie.mkv", 4000 * MB), ("RARBG.com", 30)],
        R::None,
        P::Media,
        &[],
    );
    // A fake double extension with .url is still Danger.
    expect(
        "Movie",
        &[("Movie.mkv", 4000 * MB), ("movie.mkv.url", 30)],
        R::Danger,
        P::Media,
        &[Why::DoubleExtension],
    );
}

#[test]
fn installer_name_looks_at_file_name_only() {
    expect(
        "Movie",
        &[
            ("Movie.mkv", 4000 * MB),
            ("Extras/Codec Pack/readme.exe", MB),
        ],
        R::Danger,
        P::Media,
        &[Why::ProgramInMedia],
    );
}

#[test]
fn shortcut_is_danger() {
    expect(
        "Movie",
        &[("Movie.mkv", 3 * MB), ("movie launcher.lnk", 2000)],
        R::Danger,
        P::Media,
        &[Why::Shortcut],
    );
    expect(
        "Tool",
        &[("setup.exe", 50 * MB), ("Visit site.url", 100)],
        R::Caution,
        P::Software,
        &[Why::Shortcut],
    );
    expect(
        "Single",
        &[("movie launcher.lnk", 2000)],
        R::Danger,
        P::Other,
        &[Why::Shortcut],
    );
}

#[test]
fn release_named_with_big_archive_or_program() {
    let c = expect(
        "Show.S01E02.720p.WEBRip.x264",
        &[("Show.S01E02.rar", 500 * MB), ("readme.txt", 100)],
        R::Caution,
        P::Media,
        &[Why::NotMediaDespiteName],
    );
    assert_eq!(c.samples[0].index, 0);
    expect(
        "Show.S01E02.720p.WEBRip.x264",
        &[("Show.S01E02.exe", 500 * MB), ("readme.txt", 100)],
        R::Danger,
        P::Media,
        &[Why::NotMediaDespiteName],
    );
    // A smaller program next to the huge archive is still a program in media.
    expect(
        "Film 2160p BluRay",
        &[("film.zip", 500 * MB), ("a.exe", MB)],
        R::Danger,
        P::Media,
        &[Why::NotMediaDespiteName, Why::ProgramInMedia],
    );
}

#[test]
fn blu_ray_jar_is_not_flagged() {
    expect(
        "Disc.2160p.BluRay",
        &[
            ("BDMV/STREAM/00000.m2ts", 30_000 * MB),
            ("BDMV/JAR/00000.jar", MB),
            ("bdmv/JAR/00001/menu.JAR", MB),
            ("BDMV/BDJO/00000.bdjo", 1000),
            ("BDMV/index.bdmv", 100),
            ("CERTIFICATE/id.bdmv", 100),
        ],
        R::None,
        P::Media,
        &[],
    );
    // The exception is not a free pass for other programs.
    expect(
        "Disc",
        &[
            ("BDMV/STREAM/00000.m2ts", 30_000 * MB),
            ("BDMV/evil.exe", MB),
        ],
        R::Danger,
        P::Media,
        &[Why::ProgramInMedia],
    );
}

#[test]
fn video_course_scripts_are_caution_only() {
    let c = expect(
        "Python Course",
        &[
            ("01 Intro.mp4", 900 * MB),
            ("02 Basics.mp4", 800 * MB),
            ("code/app.js", 2000),
            ("code/run.py", 2000),
            ("code/build.sh", 2000),
        ],
        R::Caution,
        P::Media,
        &[Why::ScriptInMedia],
    );
    // .py is not on the list, so only .js and .sh are flagged.
    assert_eq!(c.flagged_files, 2);
}

#[test]
fn software_torrents_are_not_flagged() {
    // Game repack.
    let mut game: Vec<(String, u64)> = vec![("setup.exe".into(), 2 * MB)];
    for i in 0..30 {
        game.push((format!("data/lib{i}.dll"), 5 * MB));
        game.push((format!("data/fg-{i:02}.bin"), 900 * MB));
    }
    game.push(("Verify BIN files before installation.bat".into(), 500));
    let list: Vec<(&str, u64)> = game.iter().map(|(p, n)| (p.as_str(), *n)).collect();
    expect(
        "Game (2023) [FitGirl Repack]",
        &list,
        R::None,
        P::Other,
        &[],
    );
    // Linux ISO.
    expect(
        "ubuntu-24.04-desktop-amd64.iso",
        &[("ubuntu-24.04-desktop-amd64.iso", 6000 * MB)],
        R::None,
        P::Software,
        &[],
    );
    // Installer with readme, macOS app bundle and pkg.
    expect(
        "Tool",
        &[("Tool-setup.exe", 80 * MB), ("README.txt", 2000)],
        R::None,
        P::Software,
        &[],
    );
    expect(
        "App",
        &[
            ("App.app/Contents/MacOS/app", 90 * MB),
            ("App.app/Contents/Info.plist", 1000),
            ("Install App.pkg", MB),
        ],
        R::None,
        P::Software,
        &[],
    );
}

#[test]
fn music_album_and_mixed_docs_are_not_flagged() {
    expect(
        "Artist - Album [FLAC]",
        &[
            ("01 One.flac", 30 * MB),
            ("02 Two.flac", 30 * MB),
            ("cover.jpg", MB),
            ("album.cue", 2000),
            ("album.log", 2000),
        ],
        R::None,
        P::Media,
        &[],
    );
    expect(
        "Docs",
        &[
            ("a.pdf", 5 * MB),
            ("b.docx", MB),
            ("pics/c.png", MB),
            ("tool.exe", MB),
            ("script.sh", 100),
        ],
        R::None,
        P::Other,
        &[],
    );
    expect(
        "Stuff",
        &[
            ("clip.mp4", 10 * MB),
            ("big.zip", 100 * MB),
            ("tool.exe", MB),
        ],
        R::None,
        P::Mixed,
        &[],
    );
}

#[test]
fn uppercase_trailing_dot_and_whitespace_variants() {
    for bad in ["RUN.EXE", "run.exe.", "run.exe ...", "run.Exe  "] {
        expect(
            "Movie",
            &[("Movie.mkv", 4000 * MB), (bad, MB)],
            R::Danger,
            P::Media,
            &[Why::ProgramInMedia],
        );
    }
}

#[test]
fn edge_cases_do_not_flag_or_panic() {
    assert_eq!(check("", &[]), ContentCheck::default());
    assert_eq!(check("", &[("a", 0)]).profile, P::Other);
    // Zero-size files only: no media dominance, no division by zero.
    let c = check("Movie", &[("m.mkv", 0), ("x.exe", 0)]);
    assert_eq!(c.profile, P::Mixed);
    assert_eq!(c.risk, R::None);
    // Single-file torrents.
    expect("x.exe", &[("x.exe", MB)], R::None, P::Software, &[]);
    expect(
        "movie.mkv.exe",
        &[("movie.mkv.exe", MB)],
        R::Danger,
        P::Software,
        &[Why::DoubleExtension],
    );
    expect("", &[("movie.mkv", MB)], R::None, P::Media, &[]);
    // Empty path and empty components, non-ASCII, long extension.
    let owned: Vec<(Vec<String>, u64)> = vec![
        (vec![], 5),
        (vec![String::new()], 5),
        (vec!["é.ÉXE".into()], 5),
        (vec!["a.verylongextension".into()], 5),
        (vec!["...".into()], 5),
        (vec![".exe".into()], u64::MAX),
        (vec![".mkv".into()], u64::MAX),
    ];
    let c = check_files(
        "",
        owned
            .iter()
            .enumerate()
            .map(|(i, (p, n))| ContentFile::new(i, p, *n)),
    );
    assert_eq!(c.profile, P::Mixed);
}

#[test]
fn pad_and_symlink_entries_are_skipped_but_indices_are_original() {
    let owned = paths(&[
        ("Movie.mkv", 4000 * MB),
        (".pad/1", 100),
        ("link.exe", 0),
        ("x.exe", MB),
    ]);
    let c = check_files(
        "Movie",
        owned.iter().enumerate().map(|(i, (p, n))| ContentFile {
            index: i,
            path: p,
            length: *n,
            pad: i == 1,
            symlink: i == 2,
        }),
    );
    assert_eq!(c.flagged_files, 1);
    assert_eq!(c.samples[0].index, 3);
}

#[test]
fn samples_are_bounded_and_ordered() {
    let mut list: Vec<(String, u64)> = vec![("Movie.mkv".into(), 10_000 * MB)];
    for i in 0..100u64 {
        list.push((format!("p{i}.exe"), 1000 + i));
    }
    list.push(("c.js".into(), 5000 * MB));
    list.push(("movie.mkv.lnk".into(), 1));
    let l: Vec<(&str, u64)> = list.iter().map(|(p, n)| (p.as_str(), *n)).collect();
    let c = check("Movie", &l);
    assert_eq!(c.flagged_files, 102);
    assert_eq!(c.samples.len(), MAX_SAMPLES);
    assert!(c.samples.iter().all(|f| f.risk == R::Danger));
    // Largest first: p99 (index 100) down to p82, with the tiny .lnk last by size.
    assert_eq!(c.samples[0].index, 100);
    assert_eq!(c.samples[19].index, 81);
    assert!(c.reasons.contains(Why::ScriptInMedia));
}

#[test]
fn max_files_scale_completes() {
    let owned: Vec<Vec<String>> = (0..MAX_FILES)
        .map(|i| {
            vec![
                format!("dir{}", i % 97),
                if i % 3 == 0 {
                    format!("f{i}.exe")
                } else {
                    format!("f{i}.mkv.EXE")
                },
            ]
        })
        .collect();
    let c = check_files(
        "Big.1080p",
        owned
            .iter()
            .enumerate()
            .map(|(i, p)| ContentFile::new(i, p, 1 + i as u64)),
    );
    assert_eq!(c.flagged_files as usize, MAX_FILES);
    assert_eq!(c.samples.len(), MAX_SAMPLES);
    // u64 overflow of the byte sum is handled.
    let big = vec!["a.mkv".to_owned()];
    let c = check_files("x", (0..4).map(|i| ContentFile::new(i, &big, u64::MAX)));
    assert_eq!(c.profile, P::Media);
}

#[test]
fn works_on_parsed_metainfo_with_original_indices() {
    let file = |path: &[&str], len: i64| {
        V::dict()
            .with("length", len)
            .with("path", path.iter().map(|p| V::from(*p)).collect::<Vec<_>>())
    };
    let info = V::dict()
        .with("name", "Movie.2023.1080p")
        .with("piece length", 16_384)
        .with("pieces", vec![1u8; 20])
        .with(
            "files",
            vec![
                file(&["Movie.mkv"], 1000),
                file(&["movie.mkv.exe"], 10),
                file(&["notes.txt"], 5),
            ],
        );
    let meta = Metainfo::from_info_bytes(&info.to_bytes()).expect("valid torrent");
    let c = check_content(&meta);
    assert_eq!(c.risk, R::Danger);
    assert_eq!(c.profile, P::Media);
    assert_eq!(c.samples.len(), 1);
    assert_eq!(c.samples[0].index, 1);
    assert_eq!(c.samples[0].reason, Why::DoubleExtension);
}

#[test]
fn mapped_extensions_classify_local_files_without_changing_wire_metadata() {
    let info = super::v1_multi(
        "bundle",
        vec![
            super::v1_file(1000, &["payload.bin"], false),
            super::v1_file(10, &["notes.txt"], false),
        ],
        1010,
        16_384,
    );
    let mut meta = Metainfo::from_info_bytes(&info.to_bytes()).unwrap();
    let original = meta.clone();
    let baseline = check_content(&meta);
    assert_eq!(baseline.profile, P::Other);
    assert_eq!(baseline.risk, R::None);
    assert_eq!(
        baseline,
        check_files(
            &meta.name,
            meta.files
                .iter()
                .enumerate()
                .map(|(index, file)| { ContentFile::new(index, &file.path, file.length) }),
        )
    );

    meta.set_storage_path_mappings(vec![
        ("payload.bin".into(), "local/movie.mkv".into()),
        ("notes.txt".into(), "local/exercise.sh".into()),
    ])
    .unwrap();
    let mut visited = Vec::new();
    let mapped = crate::for_each_finding(&meta, |finding| visited.push(finding));
    assert_eq!(mapped, check_content(&meta));
    assert_eq!(mapped.profile, P::Media);
    assert_eq!(mapped.risk, R::Caution);
    assert_eq!(mapped.flagged_files, 1);
    assert_eq!(visited, mapped.samples);
    assert_eq!(visited[0].index, 1);
    assert_eq!(visited[0].reason, Why::ScriptInMedia);
    assert_eq!(meta.name, original.name);
    assert_eq!(meta.files, original.files);
    assert_eq!(meta.raw_info(), original.raw_info());
    assert_eq!(meta.info_hash, original.info_hash);

    meta.set_storage_path_mappings(Vec::new()).unwrap();
    assert_eq!(check_content(&meta), baseline);
}

#[test]
fn single_file_and_root_overrides_supply_effective_classification_names() {
    let info = V::dict()
        .with("name", "Documentary.1080p.bin")
        .with("length", 1)
        .with("piece length", 16_384)
        .with("pieces", vec![1u8; 20]);
    let mut single = Metainfo::from_info_bytes(&info.to_bytes()).unwrap();
    assert_eq!(check_content(&single).profile, P::Media);
    single
        .set_storage_path_mappings(vec![(
            "Documentary.1080p.bin".into(),
            "nested/document.txt".into(),
        )])
        .unwrap();
    assert_eq!(check_content(&single).profile, P::Other);
    assert_eq!(single.name, "Documentary.1080p.bin");

    let info = super::v1_multi(
        "bundle",
        vec![super::v1_file(1, &["payload.bin"], false)],
        1,
        16_384,
    );
    let mut multi = Metainfo::from_info_bytes(&info.to_bytes()).unwrap();
    assert_eq!(check_content(&multi).profile, P::Other);
    multi
        .set_storage_root_name("Documentary.1080p".into())
        .unwrap();
    assert_eq!(check_content(&multi).profile, P::Media);
    assert_eq!(multi.name, "bundle");
}

#[test]
fn visits_every_finding_and_returns_the_same_summary() {
    let files = (0..35)
        .map(|index| {
            let path = vec![V::from(format!("movie-{index}.mkv.exe").as_str())];
            V::dict().with("length", index + 1).with("path", path)
        })
        .collect::<Vec<_>>();
    let info = V::dict()
        .with("name", "Movie")
        .with("piece length", 16_384)
        .with("pieces", vec![1u8; 20])
        .with("files", files);
    let meta = Metainfo::from_info_bytes(&info.to_bytes()).unwrap();
    let mut findings = Vec::new();
    let summary = crate::for_each_finding(&meta, |finding| findings.push(finding));
    assert_eq!(summary, check_content(&meta));
    assert_eq!(summary.flagged_files, 35);
    assert_eq!(summary.samples.len(), MAX_SAMPLES);
    assert_eq!(
        findings
            .iter()
            .map(|finding| finding.index)
            .collect::<Vec<_>>(),
        (0..35).collect::<Vec<_>>()
    );
    assert!(
        findings
            .iter()
            .all(|finding| finding.reason == Why::DoubleExtension)
    );
}

fn arb_component() -> impl Strategy<Value = String> {
    prop_oneof![
        any::<String>(),
        "[a-zA-Z0-9 .]{0,12}",
        prop::sample::select(vec![
            "movie.mkv".to_owned(),
            "x.exe".to_owned(),
            "movie.mp4   .exe".to_owned(),
            "setup.EXE.".to_owned(),
            "a\u{202E}b.mkv".to_owned(),
            "run.sh".to_owned(),
            "BDMV".to_owned(),
            "App.app".to_owned(),
            "p.lnk".to_owned(),
            "s.zip".to_owned(),
        ]),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    #[test]
    fn arbitrary_lists_hold_invariants(
        name in prop_oneof![any::<String>(), Just("Show.S01E01.1080p".to_owned())],
        files in prop::collection::vec(
            (
                prop::collection::vec(arb_component(), 0..4),
                prop_oneof![Just(0u64), any::<u64>(), 0u64..10_000],
                any::<bool>(),
                any::<bool>(),
            ),
            0..60,
        ),
    ) {
        let input: Vec<ContentFile<'_>> = files
            .iter()
            .enumerate()
            .map(|(index, (path, length, pad, symlink))| ContentFile {
                index,
                path,
                length: *length,
                pad: *pad,
                symlink: *symlink,
            })
            .collect();
        let c = check_files(&name, input.iter().copied());
        prop_assert!(c.samples.len() <= MAX_SAMPLES);

        let mut naive = all_findings(&name, &input);
        prop_assert_eq!(c.flagged_files as usize, naive.len());
        // At most one finding per file, and never for skipped entries.
        let mut seen: Vec<usize> = naive.iter().map(|(f, _)| f.index).collect();
        seen.dedup();
        prop_assert_eq!(seen.len(), naive.len());
        for (f, _) in &naive {
            prop_assert!(!input[f.index].pad && !input[f.index].symlink);
        }
        let max = naive.iter().map(|(f, _)| f.risk).max().unwrap_or(ContentRisk::None);
        prop_assert_eq!(c.risk, max);
        prop_assert_eq!(c.samples.iter().map(|f| f.risk).max().unwrap_or(ContentRisk::None), max);
        let mut reasons = ReasonSet::EMPTY;
        for (f, _) in &naive {
            reasons.insert(f.reason);
        }
        prop_assert_eq!(c.reasons, reasons);
        naive.sort_by_key(sort_key);
        naive.truncate(MAX_SAMPLES);
        let expected: Vec<_> = naive.into_iter().map(|(f, _)| f).collect();
        prop_assert_eq!(c.samples, expected);
    }
}
