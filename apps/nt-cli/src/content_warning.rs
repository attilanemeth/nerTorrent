use nt_metainfo::{Metainfo, Reason, check_content};

pub(crate) fn print(meta: &Metainfo) {
    if let Some(line) = line(meta) {
        eprintln!("{line}");
    }
}

pub(crate) fn line(meta: &Metainfo) -> Option<String> {
    let check = check_content(meta);
    let first = check.samples.first()?;
    let path = meta.storage_relative_path(first.index);
    let leaf = path.last().map_or("", String::as_str);
    let (stem, extension) = split_extension(leaf);
    let extension = if extension.is_empty()
        && path
            .iter()
            .any(|part| split_extension(part).1.eq_ignore_ascii_case("app"))
    {
        "app"
    } else {
        extension
    };
    let with_ext = |label: &str| {
        if extension.is_empty() {
            label.to_owned()
        } else {
            format!("{label} (.{extension})")
        }
    };
    let sentence = match first.reason {
        Reason::SpoofedName => "Name contains reversed-text characters".to_owned(),
        Reason::DoubleExtension => {
            let (_, decoy) = split_extension(stem);
            format!("Real extension hidden (.{decoy}.{extension})")
        }
        Reason::Shortcut => with_ext("Windows shortcut"),
        Reason::ProgramInMedia => format!("{} in a video torrent", with_ext("Program")),
        Reason::InstallerNextToMedia => "Installer next to the video".to_owned(),
        Reason::ScriptInMedia => format!("{} in a video torrent", with_ext("Script")),
        Reason::NotMediaDespiteName => {
            "Looks like a video release, but the main file is a program/archive".to_owned()
        }
    };
    let count = check.flagged_files;
    let plural = if count == 1 { "" } else { "s" };
    Some(format!(
        "warning: {count} suspicious file{plural}: {sentence}"
    ))
}

fn split_extension(name: &str) -> (&str, &str) {
    name.trim_end_matches(['.', ' '])
        .rsplit_once('.')
        .filter(|(_, ext)| !ext.is_empty() && ext.bytes().all(|byte| byte.is_ascii_alphanumeric()))
        .unwrap_or((name, ""))
}

#[cfg(test)]
mod tests {
    use super::*;
    use nt_bencode::OwnedValue as V;

    fn torrent(name: &str, files: &[(&str, i64)]) -> Metainfo {
        let files = files
            .iter()
            .map(|(path, length)| {
                V::dict()
                    .with("path", vec![V::from(*path)])
                    .with("length", *length)
            })
            .collect::<Vec<_>>();
        let info = V::dict()
            .with("name", name)
            .with("files", files)
            .with("piece length", 16_384)
            .with("pieces", vec![1u8; 20]);
        Metainfo::from_info_bytes(&info.to_bytes()).unwrap()
    }

    #[test]
    fn one_line_uses_whole_count_and_highest_ranked_reason() {
        let danger = torrent(
            "Movie",
            &[
                ("movie.mkv", 1024),
                ("movie.MKV   .EXE", 12),
                ("lesson.js", 3),
            ],
        );
        assert_eq!(
            line(&danger).as_deref(),
            Some("warning: 2 suspicious files: Real extension hidden (.MKV.EXE)")
        );
        let caution = torrent("Course", &[("lesson.mp4", 1024), ("exercise.js", 3)]);
        assert_eq!(
            line(&caution).as_deref(),
            Some("warning: 1 suspicious file: Script (.js) in a video torrent")
        );
        let clear = torrent("Tool", &[("setup.exe", 1024)]);
        assert_eq!(line(&clear), None);
    }
}
