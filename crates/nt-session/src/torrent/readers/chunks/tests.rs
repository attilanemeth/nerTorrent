use std::pin::pin;
use std::time::Duration;

use nt_bencode::OwnedValue;
use nt_core::BLOCK_SIZE;
use nt_metainfo::{
    Metainfo,
    builder::{BuildOptions, BuildPlan, InputFile, PieceSize, TorrentFormat},
};
use proptest::prelude::*;
use tokio::sync::Semaphore;

use super::*;

use crate::Session;
use crate::torrent::tests::{
    actor_with_metainfo, dispatch_reader_request as service_one, open_verified_reader as open,
    session_config,
};

const PIECE: u32 = 2 * BLOCK_SIZE;

fn test_meta(format: TorrentFormat, sizes: &[u64]) -> Metainfo {
    let input = sizes
        .iter()
        .enumerate()
        .map(|(index, &len)| InputFile::new(vec![format!("file-{index}")], len))
        .collect();
    let plan = BuildPlan::multi(
        "geometry".into(),
        input,
        BuildOptions {
            format,
            piece_size: PieceSize::Bytes(PIECE),
            ..BuildOptions::default()
        },
    )
    .unwrap();
    let mut assembler = plan.assembler();
    if format.has_v1() {
        for piece in 0..plan.piece_count() {
            assembler
                .set_v1_piece(PieceIndex(piece), nt_core::Id20([0; 20]))
                .unwrap();
        }
    }
    if format.has_v2() {
        for (index, (_, file)) in plan.files().enumerate() {
            for piece in 0..file.length.div_ceil(u64::from(PIECE)) as u32 {
                assembler
                    .set_v2_piece(index, piece, nt_core::Id32([0x42; 32]))
                    .unwrap();
            }
        }
    }
    Metainfo::from_bytes(assembler.finish().unwrap().bytes()).unwrap()
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(48))]
    #[test]
    fn chunk_geometry_matches_v1_v2_and_hybrid_byte_layouts(
        lengths in prop::collection::vec(1..(PIECE as u64 * 2 + 19), 1..5),
        from in any::<u64>(),
        length in any::<u64>(),
        limit in 1_usize..=MAX_READ_CHUNK,
    ) {
        // Empty files between real files exercise nondecreasing layout offsets.
        let sizes: Vec<_> = lengths.into_iter().flat_map(|len| [0, len]).collect();
        for kind in [TorrentFormat::V1, TorrentFormat::V2, TorrentFormat::Hybrid] {
            let meta = test_meta(kind, &sizes);
            let layout = crate::session::layout_for(&meta, nt_storage::SymlinkPolicy::Skip).unwrap();
            let pl = u64::from(PIECE);
            let mut reference = Vec::new();
            for (file, &size) in sizes.iter().enumerate() {
                if kind.has_v2() && size > 0 {
                    reference.resize(reference.len().div_ceil(PIECE as usize) * PIECE as usize, None);
                }
                reference.extend(std::iter::repeat_n(Some(file), size as usize));
            }
            if kind == TorrentFormat::Hybrid {
                reference.resize(reference.len().div_ceil(PIECE as usize) * PIECE as usize, None);
            }
            let mut file_id = 0;
            for entry in &meta.files {
                if entry.pad {
                    prop_assert!(reference[entry.offset as usize..(entry.offset + entry.length) as usize]
                        .iter().all(Option::is_none));
                    continue;
                }
                prop_assert_eq!(entry.length, sizes[file_id]);
                let id = file_id;
                file_id += 1;
                if entry.length == 0 {
                    let span = FileSpan { layout_file: 0, start: entry.offset, len: 0 };
                    prop_assert_eq!(span.extent(0, 0, PIECE, |_| PIECE, limit), Err(ReaderError::InvalidRange));
                    continue;
                }
                let cursor = from % entry.length;
                let end = cursor + 1 + length % (entry.length - cursor);
                let at = entry.offset + cursor;
                let piece = PieceIndex((at / pl) as u32);
                let offset = (at % pl) as u32;
                let layout_idx = layout.slices(piece, offset, 1).unwrap().next().unwrap().file;
                let span = FileSpan { layout_file: layout_idx, start: entry.offset, len: entry.length };
                let extent = span.extent(cursor, end, PIECE, |p| meta.piece_len(PieceIndex(p)), limit).unwrap();
                let expected = ((end - cursor) as usize).min((pl - u64::from(offset)) as usize).min(limit);
                prop_assert_eq!(extent, Extent { piece, offset, len: expected as u32 });
                prop_assert!(reference[at as usize..at as usize + expected].iter().all(|&b| b == Some(id)));
                let mut slices = layout.slices(piece, offset, expected as u32).unwrap();
                let stored = slices.next().unwrap();
                prop_assert_eq!((stored.file, stored.file_offset, stored.pad), (layout_idx, cursor, false));
                prop_assert!(slices.next().is_none());
            }
        }
    }

    #[test]
    fn geometry_checks_extreme_offsets_without_wrapping(start in any::<u64>(), tail in any::<u64>()) {
        let span = FileSpan { layout_file: 0, start, len: u64::MAX };
        prop_assert_eq!(span.extent(u64::MAX, u64::MAX, PIECE, |_| PIECE, MAX_READ_CHUNK),
            Err(ReaderError::InvalidRange));
        let cursor = u64::MAX - tail;
        if start > tail || tail == 0 || (start + cursor) / u64::from(PIECE) > u64::from(u32::MAX) {
            prop_assert_eq!(span.extent(cursor, cursor.saturating_add(1), PIECE, |_| PIECE, MAX_READ_CHUNK),
                Err(ReaderError::InvalidRange));
        }
    }
}

fn torrent(name: &str, len: u32, piece_size: u32, hashes: Vec<u8>) -> Arc<Metainfo> {
    let info = OwnedValue::dict()
        .with("name", name)
        .with("length", i64::from(len))
        .with("piece length", i64::from(piece_size))
        .with("pieces", hashes);
    Arc::new(Metainfo::from_bytes(&OwnedValue::dict().with("info", info).to_bytes()).unwrap())
}

#[tokio::test(start_paused = true)]
async fn window_owner_is_last_open_or_seek_and_old_cleanup_does_not_clear_it() {
    let session = Session::new(session_config()).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let len = 4096;
    let (mut actor, mut mailbox, _, _) = actor_with_metainfo(
        &session,
        dir.path(),
        torrent("short", len, 1, vec![0; len as usize * 20]),
    );
    actor.set_state(TorrentState::Downloading);
    actor.set_queued(false);
    let payload = Arc::new(Semaphore::new(4 * MAX_READ_CHUNK));
    let older = open(&mut actor, &mut mailbox, Arc::clone(&payload), Some(1)).await;
    {
        let mut reading = pin!(older.pull(0, u64::from(len)));
        service_one(&mut actor, &mut mailbox, reading.as_mut()).await;
        assert_eq!(actor.chunks.window, Some((1, 0)));
    }

    let newer = open(&mut actor, &mut mailbox, payload, Some(2)).await;
    assert!(actor.stream.is_none());
    {
        let mut reading = pin!(older.pull(0, u64::from(len)));
        service_one(&mut actor, &mut mailbox, reading.as_mut()).await;
        assert!(actor.stream.is_none(), "older reader is passive");
    }
    older.seek(3);
    actor.on_msg(mailbox.recv().await.unwrap()).await;
    let mut reading = pin!(older.pull(1203, u64::from(len)));
    service_one(&mut actor, &mut mailbox, reading.as_mut()).await;
    assert_eq!(actor.chunks.window, Some((3, 0)));

    drop(newer);
    tokio::time::advance(Duration::from_secs(3)).await;
    actor.stream_tick(maintenance::now());
    assert_eq!(actor.chunks.window, Some((3, 0)));
    actor.clear_streaming();
    actor.explicit_playback(false);
    assert_eq!(reading.await, Err(ReaderError::Superseded));
    assert!(actor.stream.is_none());
}

#[tokio::test(start_paused = true)]
async fn store_waiter_cancels_and_disk_completion_releases_the_exact_reservation() {
    let session = Session::new(session_config()).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let name = "budget";
    let data = b"verified";
    std::fs::write(dir.path().join(name), data).unwrap();
    let (mut actor, mut mailbox, mut io, _) = actor_with_metainfo(
        &session,
        dir.path(),
        torrent(
            name,
            data.len() as u32,
            PIECE,
            nt_hash::sha1(data).0.to_vec(),
        ),
    );
    actor.mark_checked_piece(0);
    actor.set_state(TorrentState::Downloading);
    actor.set_queued(false);
    let payload = Arc::new(Semaphore::new(2 * MAX_READ_CHUNK));
    let reader = open(&mut actor, &mut mailbox, Arc::clone(&payload), None).await;
    let store = session.shared.store.clone();
    let full = store.try_reserve(store.capacity()).unwrap();

    {
        let mut read = pin!(reader.pull(1, 4));
        service_one(&mut actor, &mut mailbox, read.as_mut()).await;
        assert_eq!(actor.range_reads, 0);
        assert!(
            actor
                .chunks
                .waiting
                .values()
                .any(|request| request.grant.is_some())
        );
    }
    tokio::time::advance(Duration::from_secs(2)).await;
    actor.pump_chunks();
    assert!(actor.chunks.waiting.is_empty());
    assert_eq!(payload.available_permits(), 2 * MAX_READ_CHUNK);

    let result = {
        let mut read = pin!(reader.pull(1, 4));
        service_one(&mut actor, &mut mailbox, read.as_mut()).await;
        drop(full);
        let grant = crate::torrent::tests::next_disk_event(&mut io).await;
        assert!(matches!(grant, IoEvent::ReadGranted { .. }));
        actor.on_io(grant);
        assert_eq!(store.reserved_bytes(), 3);
        assert_eq!(actor.range_reads, 1);
        actor.on_io(crate::torrent::tests::next_disk_event(&mut io).await);
        assert_eq!(store.reserved_bytes(), 0);
        assert_eq!(actor.range_reads, 0);
        read.await.unwrap()
    };
    assert_eq!(result, &data[1..4]);
    assert_eq!(payload.available_permits(), MAX_READ_CHUNK);
    drop(result);
    assert_eq!(payload.available_permits(), 2 * MAX_READ_CHUNK);
}

#[tokio::test(start_paused = true)]
async fn chunk_completions_are_routed_by_request_and_short_results_fail() {
    let session = Session::new(session_config()).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let name = "results";
    let data = b"abcdefgh";
    std::fs::write(dir.path().join(name), data).unwrap();
    let (mut actor, mut mailbox, mut io, _) = actor_with_metainfo(
        &session,
        dir.path(),
        torrent(
            name,
            data.len() as u32,
            PIECE,
            nt_hash::sha1(data).0.to_vec(),
        ),
    );
    actor.mark_checked_piece(0);
    actor.set_state(TorrentState::Downloading);
    actor.set_queued(false);
    let payload = Arc::new(Semaphore::new(2 * MAX_READ_CHUNK));
    let reader = open(&mut actor, &mut mailbox, Arc::clone(&payload), None).await;
    let mut a = pin!(reader.pull(0, 4));
    let mut b = pin!(reader.pull(4, 8));
    service_one(&mut actor, &mut mailbox, a.as_mut()).await;
    service_one(&mut actor, &mut mailbox, b.as_mut()).await;
    let IoEvent::ChunkDone(a_done) = crate::torrent::tests::next_disk_event(&mut io).await else {
        panic!("missing chunk completion");
    };
    let IoEvent::ChunkDone(b_done) = crate::torrent::tests::next_disk_event(&mut io).await else {
        panic!("missing second chunk completion");
    };
    let (mut a_done, b_done) = if a_done.id < b_done.id {
        (a_done, b_done)
    } else {
        (b_done, a_done)
    };
    a_done.result = Ok(Bytes::from_static(b"a"));
    actor.on_io(IoEvent::ChunkDone(b_done));
    actor.on_io(IoEvent::ChunkDone(a_done));
    assert_eq!(&b.await.unwrap()[..], &data[4..8]);
    assert_eq!(a.await, Err(ReaderError::Io));
    assert_eq!(payload.available_permits(), 2 * MAX_READ_CHUNK);
}

#[tokio::test(start_paused = true)]
async fn cancelling_an_issued_chunk_holds_credit_until_its_disk_reply_drains() {
    let session = Session::new(session_config()).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let name = "drain";
    std::fs::write(dir.path().join(name), b"payload").unwrap();
    let (mut actor, mut mailbox, mut io, _) = actor_with_metainfo(
        &session,
        dir.path(),
        torrent(name, 7, PIECE, nt_hash::sha1(b"payload").0.to_vec()),
    );
    actor.mark_checked_piece(0);
    actor.set_state(TorrentState::Downloading);
    actor.set_queued(false);
    let payload = Arc::new(Semaphore::new(2 * MAX_READ_CHUNK));
    let reader = open(&mut actor, &mut mailbox, Arc::clone(&payload), None).await;
    {
        let mut read = pin!(reader.pull(0, 7));
        service_one(&mut actor, &mut mailbox, read.as_mut()).await;
    }
    drop(reader);
    assert_eq!(actor.range_reads, 1);
    assert_eq!(payload.available_permits(), MAX_READ_CHUNK);
    actor.on_io(crate::torrent::tests::next_disk_event(&mut io).await);
    assert_eq!(actor.range_reads, 0);
    assert_eq!(session.shared.store.reserved_bytes(), 0);
    assert_eq!(payload.available_permits(), 2 * MAX_READ_CHUNK);
}
