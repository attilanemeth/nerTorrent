#![allow(clippy::unwrap_used)]

use std::collections::HashMap;
use std::future::{Future, poll_fn};
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::Poll;

use nt_bencode::OwnedValue;
use nt_core::PieceIndex;

use super::*;
use crate::{Session, SessionConfig, TorrentState};

// The response variants for malformed and hanging HTTP are used by the integration tests.
#[allow(dead_code)]
#[path = "../../tests/webseed/http.rs"]
mod http;
use http::{Reply, Server, honest};

const BLOCK: usize = BLOCK_SIZE as usize;
const PIECE: usize = 2 * BLOCK;
const TIMEOUT: Duration = Duration::from_secs(8);
const NAME: &str = "split";

fn torrent(files: &[(String, Vec<u8>, bool)], seeds: &[String]) -> Metainfo {
    let contents: Vec<_> = files
        .iter()
        .flat_map(|(_, data, _)| data.iter().copied())
        .collect();
    let pieces: Vec<_> = contents
        .chunks(PIECE)
        .flat_map(|chunk| nt_hash::sha1(chunk).0)
        .collect();
    let files: Vec<_> = files
        .iter()
        .map(|(name, data, pad)| {
            let file = OwnedValue::dict()
                .with("length", data.len() as i64)
                .with("path", vec![OwnedValue::from(name.as_str())]);
            if *pad { file.with("attr", "p") } else { file }
        })
        .collect();
    let info = OwnedValue::dict()
        .with("name", NAME)
        .with("piece length", PIECE as i64)
        .with("pieces", pieces)
        .with("files", files);
    let urls: Vec<_> = seeds
        .iter()
        .map(|url| OwnedValue::from(url.as_str()))
        .collect();
    let bytes = OwnedValue::dict()
        .with("info", info)
        .with("url-list", urls)
        .to_bytes();
    Metainfo::from_bytes(&bytes).unwrap()
}

fn served_files(files: &[(String, Vec<u8>, bool)]) -> Arc<HashMap<String, Vec<u8>>> {
    Arc::new(
        files
            .iter()
            .filter(|(_, _, pad)| !pad)
            .map(|(name, data, _)| (format!("/{NAME}/{name}"), data.clone()))
            .collect(),
    )
}

async fn session(capacity: usize) -> Session {
    Session::new(SessionConfig {
        listen_addr: None,
        enable_trackers: false,
        enable_dht: false,
        store_buffer_bytes: capacity,
        webseed_allow_local: true,
        webseed_request_timeout: 2 * TIMEOUT,
        queue: crate::queue::QueueConfig::unlimited(),
        ..SessionConfig::default()
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn webseed_continuations_start_with_a_peer_waiting_for_store() {
    // The last file of each block cannot start until a lane frees up, by which time the
    // peer waiter is queued. Reserving individual ranges would leave both blocks short.
    let fragment_sizes = [BLOCK / 4, BLOCK / 2, BLOCK / 4];
    let mut files = Vec::new();
    for i in 0..2 {
        for (j, &len) in fragment_sizes.iter().enumerate() {
            files.push((format!("{i}-{j}.bin"), vec![(i * 10 + j) as u8; len], false));
        }
    }
    let map = served_files(&files);
    let open = Arc::new(AtomicBool::new(false));
    let handler = Arc::new({
        let open = Arc::clone(&open);
        move |_, request: &http::Request| {
            Reply::Until(Arc::clone(&open), Box::new(honest(&map, request, false)))
        }
    });
    let first = Server::start(handler.clone()).await;
    let second = Server::start(handler).await;
    let dir = tempfile::tempdir().unwrap();
    let session = session(PIECE).await;
    assert_eq!(session.shared.chunk_limit, BLOCK);
    let mut handle = session
        .add_torrent(
            torrent(&files, &[first.url("/"), second.url("/")]),
            dir.path(),
        )
        .unwrap();
    let store = &session.shared.store;
    tokio::time::timeout(TIMEOUT, async {
        // Both seeds have filled their two HTTP lanes, with responses still gated.
        while first.hits() < LANES || second.hits() < LANES {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        // Poll while the gate is closed to put a peer-sized waiter at the FIFO head.
        let mut waiter = std::pin::pin!(store.reserve(BLOCK));
        poll_fn(|cx| {
            assert!(waiter.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
        open.store(true, Ordering::SeqCst);
        assert_eq!(waiter.await.bytes(), BLOCK);
        let stats = handle.wait_complete().await;
        assert_eq!(stats.state, TorrentState::Seeding, "{:?}", stats.error);
        assert_eq!(stats.peers, 0);
        assert_eq!(stats.webseed_downloaded, PIECE as u64);
    })
    .await
    .expect("web seeds stalled behind the store waiter");
    assert_eq!(store.reserved_bytes(), 0);
    for (name, data, _) in files {
        assert_eq!(
            std::fs::read(dir.path().join(NAME).join(name)).unwrap(),
            data
        );
    }
}

#[tokio::test]
async fn webseed_http_failure_releases_the_split_block_to_a_queued_waiter() {
    let files = [
        ("first".to_owned(), vec![1; BLOCK / 4], false),
        ("hanging".to_owned(), vec![2; BLOCK / 2], false),
        ("missing".to_owned(), vec![3; BLOCK / 4], false),
    ];
    let map = served_files(&files);
    let gate = Arc::new(AtomicBool::new(false));
    let open = Arc::clone(&gate);
    let server = Server::start(Arc::new(move |_, req| match req.path.rsplit('/').next() {
        Some("hanging") => Reply::Hang,
        Some("missing") => Reply::Until(Arc::clone(&open), Box::new(http::status(404))),
        _ => honest(&map, req, false),
    }))
    .await;
    let dir = tempfile::tempdir().unwrap();
    let session = session(BLOCK).await;
    let _handle = session
        .add_torrent(torrent(&files, &[server.url("/")]), dir.path())
        .unwrap();
    let store = &session.shared.store;
    tokio::time::timeout(TIMEOUT, async {
        // The third request can start only after the first fragment reaches the slot.
        while server.hits() < 3 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(store.reserved_bytes(), BLOCK);
        let mut waiter = std::pin::pin!(store.reserve(BLOCK));
        poll_fn(|cx| {
            assert!(waiter.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
        gate.store(true, Ordering::SeqCst);
        let permit = waiter.await;
        assert_eq!(permit.bytes(), BLOCK);
        drop(permit);
        assert_eq!(store.reserved_bytes(), 0);
    })
    .await
    .expect("failed request left a block reservation behind");
}

#[tokio::test]
async fn webseed_whole_block_rounding_and_padding_stay_within_the_store_budget() {
    let pad = BLOCK / 4;
    let payload = vec![0x42; PIECE - 2 * pad];
    let files = [
        ("lead-pad".to_owned(), vec![0; pad], true),
        ("payload".to_owned(), payload.clone(), false),
        ("tail-pad".to_owned(), vec![0; pad], true),
    ];
    let split = (BLOCK - pad) as u64;
    for (capacity, expected_ranges) in [
        (4 * BLOCK, vec![(0, payload.len() as u64 - 1)]),
        (
            3 * BLOCK,
            vec![(0, split - 1), (split, payload.len() as u64 - 1)],
        ),
    ] {
        let map = served_files(&files);
        let open = Arc::new(AtomicBool::new(false));
        let (seen, mut requests) = mpsc::unbounded_channel();
        let gate = Arc::clone(&open);
        let server = Server::start(Arc::new(move |_, request| {
            seen.send(request.range.unwrap()).unwrap();
            Reply::Until(Arc::clone(&gate), Box::new(honest(&map, request, false)))
        }))
        .await;
        let dir = tempfile::tempdir().unwrap();
        let session = session(capacity).await;
        let mut handle = session
            .add_torrent(torrent(&files, &[server.url("/")]), dir.path())
            .unwrap();
        tokio::time::timeout(TIMEOUT, async {
            let mut ranges = Vec::new();
            for _ in &expected_ranges {
                ranges.push(requests.recv().await.unwrap());
            }
            ranges.sort_unstable();
            assert_eq!(ranges, expected_ranges);
            let store = &session.shared.store;
            assert_eq!(store.reserved_bytes(), PIECE);
            open.store(true, Ordering::SeqCst);
            let stats = handle.wait_complete().await;
            assert_eq!(stats.state, TorrentState::Seeding, "{:?}", stats.error);
            assert_eq!(stats.webseed_downloaded, payload.len() as u64);
            assert_eq!(store.reserved_bytes(), 0);
            assert_eq!(
                std::fs::read(dir.path().join(NAME).join("payload")).unwrap(),
                payload
            );
            assert!(!dir.path().join(NAME).join("lead-pad").exists());
            assert!(!dir.path().join(NAME).join("tail-pad").exists());
        })
        .await
        .expect("padded web-seed download stalled");
    }
}

#[test]
fn webseed_slot_releases_padding_at_handoff() {
    let store = nt_storage::StoreBuffer::new(BLOCK);
    let mut slot = Slot::new(BLOCK_SIZE, store.try_reserve(BLOCK).unwrap());
    let pad = BLOCK_SIZE / 4;
    slot.add_zeros(pad);
    slot.add_zeros(pad);
    assert!(slot.add(pad, Bytes::from(vec![1; BLOCK / 2])));
    assert!(slot.is_complete());
    assert_eq!(store.reserved_bytes(), BLOCK);
    let (data, permit) = slot.into_parts();
    assert_eq!(data.len(), BLOCK);
    assert_eq!(permit.bytes(), BLOCK / 2);
    assert_eq!(store.reserved_bytes(), BLOCK / 2);
    drop(permit);
    assert_eq!(store.reserved_bytes(), 0);
}

#[tokio::test]
async fn webseed_continuations_use_existing_reservations_in_fifo_order() {
    let files = [
        ("first".to_owned(), vec![1; BLOCK / 2], false),
        ("shared".to_owned(), vec![2; BLOCK], false),
        ("last".to_owned(), vec![3; BLOCK / 2], false),
    ];
    let meta = torrent(&files, &[]);
    let limit = NonZeroU32::new(2 * BLOCK_SIZE).unwrap();
    let first = BlockRef {
        piece: PieceIndex(0),
        offset: 0,
        len: BLOCK_SIZE,
    };
    let second = BlockRef {
        offset: BLOCK_SIZE,
        ..first
    };
    let mut downloads = plan_downloads(&meta, vec![first, second], limit).unwrap();
    assert_eq!(downloads.len(), 1);
    let download = downloads.pop().unwrap();
    assert_eq!(download.bytes, PIECE);
    let store = nt_storage::StoreBuffer::new(PIECE);
    let mut slots = BTreeMap::new();
    let permit = store.try_reserve(download.bytes).unwrap();
    let requests = download.admit(permit, &mut slots);
    assert_eq!(requests.len(), 3);
    let add_range = |slots: &mut BTreeMap<BlockRef, Slot>, request: &RangeRequest| {
        let (_, payload, _) = &files[request.file_index()];
        let mut start = request.range().start() as usize;
        for span in request.spans() {
            let end = start + span.len as usize;
            let bytes = Bytes::copy_from_slice(&payload[start..end]);
            assert!(slots.get_mut(&span.block).unwrap().add(span.offset, bytes));
            start = end;
        }
    };
    add_range(&mut slots, &requests[1]);
    assert!(slots.values().all(|slot| !slot.is_complete()));
    assert_eq!(store.reserved_bytes(), PIECE);
    let mut waiter = std::pin::pin!(store.reserve(BLOCK));
    poll_fn(|cx| {
        assert!(waiter.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
    add_range(&mut slots, &requests[0]);
    add_range(&mut slots, &requests[2]);
    for slot in slots.into_values() {
        assert!(slot.is_complete());
        assert_eq!(slot.into_parts().1.bytes(), BLOCK);
    }
    assert_eq!(
        tokio::time::timeout(TIMEOUT, waiter).await.unwrap().bytes(),
        BLOCK
    );
    assert_eq!(store.reserved_bytes(), 0);
}

#[test]
fn webseed_groups_follow_transitive_connections_in_the_original_plan() {
    // The second file joins blocks 0 and 1, the third joins 1 and 2. Block 3
    // has its own file, and the final block is entirely local padding.
    let files = [
        ("first".to_owned(), vec![1; BLOCK / 2], false),
        ("second".to_owned(), vec![2; BLOCK], false),
        ("third".to_owned(), vec![3; BLOCK], false),
        ("fourth".to_owned(), vec![4; BLOCK / 2], false),
        ("independent".to_owned(), vec![5; BLOCK], false),
        ("padding".to_owned(), vec![0; BLOCK], true),
    ];
    let meta = torrent(&files, &[]);
    let size = 5 * BLOCK_SIZE;
    let blocks: Vec<_> = (0..5)
        .rev()
        .map(|i| BlockRef {
            piece: PieceIndex(i / 2),
            offset: (i % 2) * BLOCK_SIZE,
            len: BLOCK_SIZE,
        })
        .collect();
    let limit = NonZeroU32::new(size).unwrap();
    let original = Planner::new(&meta, limit).plan_blocks(&blocks).unwrap();
    assert!(plan_downloads(&meta, blocks.clone(), NonZeroU32::new(size - 1).unwrap()).is_err());
    let groups = plan_downloads(&meta, blocks, limit).unwrap();
    assert_eq!(groups.len(), 3);
    assert_eq!(groups[0].bytes, 3 * BLOCK);
    assert_eq!(groups[0].plan.requests, original.requests[..4]);
    assert_eq!(groups[1].bytes, BLOCK);
    assert_eq!(groups[1].plan.requests, original.requests[4..]);
    assert_eq!(groups[2].bytes, BLOCK);
    assert!(groups[2].plan.requests.is_empty());
    assert_eq!(groups[2].plan.padding, original.padding);
}
