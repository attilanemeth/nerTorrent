use nt_bencode::OwnedValue as B;

use super::*;

#[test]
fn builds_urls_from_raw_components() {
    type Case<'a> = (&'a str, &'a [u8], &'a [&'a [u8]], &'a str);
    let cases: &[Case<'_>] = &[
        (
            "https://seed.test/pub/",
            b"file.txt",
            &[],
            "https://seed.test/pub/file.txt",
        ),
        (
            "https://seed.test/pub/file.txt?token=a%2Fb+z",
            b"unused",
            &[],
            "https://seed.test/pub/file.txt?token=a%2Fb+z",
        ),
        (
            "https://seed.test/pub%20root/?token=a%2Fb+z&n=#frag",
            b"my file.txt",
            &[],
            "https://seed.test/pub%20root/my%20file.txt?token=a%2Fb+z&n=",
        ),
        (
            "https://seed.test/pub/?source=cdn/",
            "Árvíz".as_bytes(),
            &["日本".as_bytes(), b"cover #1"],
            "https://seed.test/pub/%C3%81rv%C3%ADz/%E6%97%A5%E6%9C%AC/cover%20%231?source=cdn/",
        ),
        (
            "http://seed.test/",
            b"a-._~09Zz",
            &[b"!$&'()*+,;=:@/?#%[]", b"\xff"],
            "http://seed.test/a-._~09Zz/%21%24%26%27%28%29%2A%2B%2C%3B%3D%3A%40%2F%3F%23%25%5B%5D/%FF",
        ),
        (
            "http://seed.test/file?token=/",
            b"unused",
            &[],
            "http://seed.test/file?token=/",
        ),
    ];
    for &(base, name, path, expected) in cases {
        let seed = SeedUrl::parse(base).unwrap();
        assert_eq!(seed.file_url(name, path).unwrap().as_str(), expected);
    }
}

#[test]
fn rejects_non_http_urls_ambiguous_directory_roots_and_dot_components() {
    for raw in [
        "file:///file",
        "ftp://seed.test/file",
        "https://user:pass@seed.test/",
        "/seed",
    ] {
        assert_eq!(SeedUrl::parse(raw).unwrap_err(), UrlError::InvalidSeed);
    }
    let direct = SeedUrl::parse("https://seed.test/file").unwrap();
    assert_eq!(
        direct.file_url(b"root", &[b"x"]),
        Err(UrlError::DirectoryRequired)
    );
    let directory = SeedUrl::parse("https://seed.test/pub/").unwrap();
    for part in [b"".as_slice(), b".", b".."] {
        assert_eq!(
            directory.file_url(b"root", &[part]),
            Err(UrlError::InvalidComponent)
        );
    }
}

#[test]
fn v1_uses_original_bytes_and_explicit_file_list() {
    let files = vec![
        B::dict()
            .with("length", 1)
            .with("path", vec![B::from("ignored")])
            .with("path.utf-8", vec![B::from(b"z?\xff".as_slice())]),
        B::dict()
            .with("length", 1)
            .with("path", vec![B::from("pad")])
            .with("attr", "p"),
    ];
    let info = B::dict()
        .with("name", "ignored")
        .with("name.utf-8", "root:name")
        .with("files", files)
        .with("piece length", 4)
        .with("pieces", vec![0; 20]);
    let meta = Metainfo::from_info_bytes(&info.to_bytes()).unwrap();
    let paths = TorrentPaths::from_metainfo(&meta).unwrap();
    let seed = SeedUrl::parse("https://seed.test/").unwrap();
    assert_eq!(
        paths.file_url(&seed, 0).unwrap().as_str(),
        "https://seed.test/root%3Aname/z%3F%FF"
    );
    assert_eq!(paths.file_url(&seed, 1), Err(UrlError::UnavailableFile));
    assert_eq!(paths.file_url(&seed, 2), Err(UrlError::UnavailableFile));

    let info = B::dict()
        .with("name", "a")
        .with("piece length", 4)
        .with("pieces", vec![0; 20])
        .with(
            "files",
            vec![B::dict().with("length", 1).with("path", vec![B::from("a")])],
        );
    let meta = Metainfo::from_info_bytes(&info.to_bytes()).unwrap();
    assert_eq!(
        TorrentPaths::from_metainfo(&meta)
            .unwrap()
            .file_url(&seed, 0)
            .unwrap()
            .path(),
        "/a/a"
    );
}

#[test]
fn v2_uses_raw_tree_paths() {
    let info = B::dict()
        .with("name", "root")
        .with("piece length", 16384)
        .with("meta version", 2)
        .with(
            "file tree",
            B::dict().with(
                b"\xff?".as_slice(),
                B::dict().with(
                    "",
                    B::dict().with("length", 1).with("pieces root", vec![1; 32]),
                ),
            ),
        );
    let meta = Metainfo::from_info_bytes(&info.to_bytes()).unwrap();
    let seed = SeedUrl::parse("https://seed.test/").unwrap();
    let paths = TorrentPaths::from_metainfo(&meta).unwrap();
    assert_eq!(paths.file_url(&seed, 0).unwrap().path(), "/root/%FF%3F");
}
