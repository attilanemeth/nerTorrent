//! Minimal torrent generator for the loopback interoperability harness.

use std::env;
use std::fs;

use nt_metainfo::builder::{BuildOptions as MetainfoOptions, PieceSize, TorrentFormat};
use nt_storage::create::{BuildInput, BuildOptions, CancellationToken, build_torrent};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = env::args_os().skip(1).collect::<Vec<_>>();
    let [source, output, format, piece_length] = args
        .try_into()
        .map_err(|_| "usage: create_torrent SOURCE OUTPUT {v1|hybrid} PIECE_BYTES")?;
    let format = match format.to_str() {
        Some("v1") => TorrentFormat::V1,
        Some("hybrid") => TorrentFormat::Hybrid,
        _ => return Err("format must be v1 or hybrid".into()),
    };
    let piece_size = PieceSize::Bytes(piece_length.to_str().ok_or("invalid piece size")?.parse()?);
    let created = build_torrent(
        BuildInput::Path(source.into()),
        BuildOptions {
            metainfo: MetainfoOptions {
                format,
                piece_size,
                private: true,
                ..MetainfoOptions::default()
            },
            ..BuildOptions::default()
        },
        &CancellationToken::default(),
        |_| {},
    )?;
    fs::write(output, created.torrent.bytes())?;
    Ok(())
}
