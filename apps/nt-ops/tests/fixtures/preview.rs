// V1 fixture with distinct non-padding paths, empty files, and optional padding.

use std::io::Write;

pub fn many_files(root: &str, count: usize, suffix: &str, padding: bool) -> Vec<u8> {
    files_with_directories(root, count, suffix, padding, |_| None)
}

pub fn files_with_directories<'a>(
    root: &str,
    count: usize,
    suffix: &str,
    padding: bool,
    directory: impl Fn(usize) -> Option<&'a str>,
) -> Vec<u8> {
    let mut torrent = b"d4:infod5:filesl".to_vec();
    let mut size = 0_usize;
    for i in 0..=count {
        if padding && (i % 120 <= 1 || i == count) {
            let path = format!("pad-{i}");
            write!(torrent, "d4:attr1:p6:lengthi1e4:pathl{}:{path}ee", path.len()).expect("write fixture bytes");
            size += 1;
        }
        if i < count {
            let length = usize::from(i % 7 != 0);
            let path = format!("file-{i}{suffix}");
            write!(torrent, "d6:lengthi{length}e4:pathl").expect("write fixture bytes");
            if let Some(dir) = directory(i) {
                write!(torrent, "{}:{dir}", dir.len()).expect("write directory");
            }
            write!(torrent, "{}:{path}ee", path.len()).expect("write fixture bytes");
            size += length;
        }
    }
    let piece_bytes = size.div_ceil(16_384_usize) * 20;
    write!(
        torrent, "e4:name{}:{root}12:piece lengthi16384e6:pieces{piece_bytes}:",
        root.len()
    ).expect("write fixture bytes");
    torrent.resize(torrent.len() + piece_bytes, b'x');
    torrent.extend_from_slice(b"ee");
    torrent
}
