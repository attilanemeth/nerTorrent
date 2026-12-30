use nt_bencode::OwnedValue;
use nt_core::BLOCK_SIZE;
use nt_storage::bound::SaveDirectory;

use super::*;
use crate::session::{layout_for, stat_fn};
use crate::trackers::Trackers;
use crate::webseed::WebEnd;
use crate::{SaveLocation, SaveVolume, Session, SessionConfig, UtpPolicy};

mod rebind;
mod saved_privacy;
mod seed_admission;
mod tracker_registration;
mod verify_write;

#[tokio::test]
async fn file_status_uses_verified_ranges_and_original_indices() {
    let session = session().await;
    let dir = tempfile::tempdir().unwrap();
    let piece = i64::from(BLOCK_SIZE);
    let file = |name, length| {
        OwnedValue::dict()
            .with("length", length)
            .with("path", vec![OwnedValue::from(name)])
    };
    let info = OwnedValue::dict()
        .with("name", "indexed-v1")
        .with("piece length", piece)
        .with("pieces", vec![0_u8; 40])
        .with(
            "files",
            vec![
                file("a.bin", 7),
                file("pad", 3).with("attr", "p"),
                file("b.bin", piece),
                file("empty.bin", 0),
            ],
        );
    let bytes = OwnedValue::dict().with("info", info).to_bytes();
    let meta = Arc::new(Metainfo::from_bytes(&bytes).unwrap());
    let (mut actor, _, _, _) = actor_with_metainfo(&session, dir.path(), meta);
    actor.mark_checked_piece(0);
    let mut held = Bitfield::new(1);
    held.set(0);
    actor.restored_partial.insert(PieceIndex(1), held);
    actor.file_prio[2] = Priority::High;
    let rows = actor.file_status(&[2, 0, 3, 2]).unwrap();
    assert_eq!(
        rows.iter().map(|row| row.downloaded).collect::<Vec<_>>(),
        [u64::from(BLOCK_SIZE) - 10, 7, 0, u64::from(BLOCK_SIZE) - 10],
    );
    assert_eq!(rows[0].priority, Priority::High);
    assert_eq!(rows[2].size, 0);
    assert_eq!(
        actor.file_status(&[0, 1]),
        Err(crate::FilePriorityError::BadIndex)
    );

    use nt_metainfo::builder::{BuildOptions, BuildPlan, InputFile, PieceSize, TorrentFormat};
    let plan = BuildPlan::multi(
        "indexed-v2".into(),
        [("a.bin", 1), ("b.bin", 3), ("empty.bin", 0)]
            .into_iter()
            .map(|(name, len)| InputFile::new(vec![name.into()], len))
            .collect(),
        BuildOptions {
            format: TorrentFormat::V2,
            piece_size: PieceSize::Bytes(BLOCK_SIZE),
            ..BuildOptions::default()
        },
    )
    .unwrap();
    let mut assembler = plan.assembler();
    assembler.set_v2_piece(0, 0, nt_hash::sha256(b"a")).unwrap();
    assembler
        .set_v2_piece(1, 0, nt_hash::sha256(b"bbb"))
        .unwrap();
    let meta = Arc::new(assembler.finish().unwrap().metainfo);
    let (mut actor, _, _, _) = actor_with_metainfo(&session, dir.path(), meta);
    assert!(actor.file_status_layout.is_none());
    actor.mark_checked_piece(1);
    actor.file_prio[2] = Priority::Low;
    let rows = actor.file_status(&[1, 0, 2]).unwrap();
    assert_eq!(rows[0].downloaded, 3);
    assert_eq!(rows[0].priority, Priority::Low);
    assert_eq!(rows[1].downloaded, 0);
    assert_eq!(rows[2].size, 0);
    assert_eq!(actor.file_status_layout.as_deref(), Some(&[0, 2, 4][..]));
}

#[derive(Clone, Default)]
struct Log(Arc<Mutex<Vec<u8>>>);

impl Log {
    fn capture<T>(&self, action: impl FnOnce() -> T) -> T {
        let subscriber = tracing_subscriber::fmt()
            .with_writer(self.clone())
            .with_ansi(false)
            .finish();
        tracing::subscriber::with_default(subscriber, action)
    }

    fn output(&self) -> String {
        String::from_utf8_lossy(&self.0.lock().unwrap()).into_owned()
    }
}

impl io::Write for Log {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for Log {
    type Writer = Log;

    fn make_writer(&'a self) -> Log {
        self.clone()
    }
}

pub(super) async fn open_verified_reader(
    actor: &mut Actor,
    mailbox: &mut mpsc::Receiver<TorrentMsg>,
    payload: Arc<tokio::sync::Semaphore>,
    order: Option<u64>,
) -> crate::SessionReader {
    let lease = std::array::from_fn(|_| {
        Arc::new(tokio::sync::Semaphore::new(1))
            .try_acquire_owned()
            .unwrap()
    });
    let mut future = std::pin::pin!(crate::SessionReader::open(
        actor.ctx.events.clone(),
        0,
        order.map(|order| (std::num::NonZeroU64::new(1 << 20).unwrap(), order)),
        lease,
        payload,
        2,
        None,
    ));
    dispatch_reader_request(actor, mailbox, future.as_mut()).await;
    future.await.unwrap()
}

pub(super) async fn dispatch_reader_request(
    actor: &mut Actor,
    mailbox: &mut mpsc::Receiver<TorrentMsg>,
    future: std::pin::Pin<&mut impl Future>,
) {
    tokio::select! {
        biased;
        _ = future => panic!("read completed without an actor message"),
        msg = mailbox.recv() => actor.on_msg(msg.unwrap()).await,
    }
}

// Keep the virtual clock fixed while waiting for an OS thread to answer.
pub(super) async fn next_disk_event(io: &mut mpsc::UnboundedReceiver<IoEvent>) -> IoEvent {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        match io.try_recv() {
            Ok(event) => return event,
            Err(mpsc::error::TryRecvError::Disconnected) => panic!("I/O channel closed"),
            Err(mpsc::error::TryRecvError::Empty) => {
                assert!(Instant::now() < deadline, "I/O worker did not reply");
                tokio::task::yield_now().await;
            }
        }
    }
}

async fn assert_only_fresh_queue_grant_dials(
    actor: &mut Actor,
    transition: impl AsyncFnOnce(&mut Actor),
) {
    let peer = "127.0.0.1:2".parse().expect("manual peer address");
    assert!(
        actor
            .network
            .as_ref()
            .is_some_and(|n| !n.cancel.is_cancelled())
    );
    actor.on_msg(TorrentMsg::AddPeers(vec![peer])).await;
    let key = actor.next_key;
    let peers_before = actor.peers.len();
    let generation = actor.queue_generation;
    let (reply, mut ack) = oneshot::channel();
    let stale = TorrentMsg::Control(
        Ctl::Queue {
            held: false,
            generation,
            force: false,
        },
        reply,
    );

    transition(actor).await;
    assert!(actor.queued && actor.paused);
    assert_ne!(actor.queue_generation, generation);
    assert_eq!(actor.next_key, key, "dialed before the fresh grant");
    actor.on_msg(stale).await;
    ack.try_recv().expect("discarded grant was acknowledged");
    assert_eq!(actor.state, TorrentState::Downloading);
    assert_eq!(actor.next_key, key, "stale grant allocated a peer");
    assert!(
        actor.queued && actor.paused,
        "stale grant released the queue hold"
    );
    assert_eq!(actor.candidates.front(), Some(&peer));

    let (reply, mut ack) = oneshot::channel();
    actor
        .on_msg(TorrentMsg::Control(
            Ctl::Queue {
                held: false,
                generation: actor.queue_generation,
                force: false,
            },
            reply,
        ))
        .await;
    ack.try_recv().expect("current grant was acknowledged");
    assert!(!actor.queued && !actor.paused);
    assert_eq!(actor.next_key, key + 1);
    assert_eq!(actor.peers.len(), peers_before + 1);
    assert!(actor.peers[&key].outgoing);
    assert_eq!(actor.peers[&key].addr, peer);
}

#[tokio::test]
async fn a_delayed_checking_grant_cannot_release_a_held_download() {
    let session = session().await;
    let dir = tempfile::tempdir().expect("save directory");
    let (mut actor, _rx, _io, _) = actor(&session, dir.path());
    assert_eq!(actor.state, TorrentState::Checking);
    assert_only_fresh_queue_grant_dials(&mut actor, async |actor| actor.finish_check()).await;
}

#[tokio::test]
async fn a_magnet_waits_for_a_download_grant_before_upgrading_peers() {
    let session = session().await;
    let dir = tempfile::tempdir().expect("save directory");
    let (mut actor, _rx, _io, _) = actor(&session, dir.path());
    // Model a magnet that has installed its metadata and been granted a checking slot.
    actor.slot_pending = false;
    actor.upgrade_peers = true;
    actor.set_queued(false);
    let key = connect_peer(&mut actor, 1);
    let (tx, commands) = crate::peer_cmd::channel(&actor.shared.memory);
    actor.peers.get_mut(&key).expect("metadata peer").tx = tx;

    let metadata_ready = || {
        use std::{
            pin::pin,
            task::{Context, Poll, Waker},
        };

        let mut cx = Context::from_waker(Waker::noop());
        std::iter::from_fn(|| match pin!(commands.recv()).poll(&mut cx) {
            Poll::Ready(cmd) => cmd,
            Poll::Pending => None,
        })
        .any(|cmd| matches!(cmd, PeerCmd::MetadataReady { .. }))
    };

    assert_only_fresh_queue_grant_dials(&mut actor, async |actor| {
        actor.finish_check();
        assert!(!metadata_ready(), "peer was upgraded with a checking slot");
    })
    .await;
    assert!(!actor.peers[&key].closing);
    assert!(metadata_ready(), "download grant did not upgrade the peer");
}

#[tokio::test]
async fn a_recheck_waits_for_a_fresh_download_grant() {
    let session = session().await;
    let dir = tempfile::tempdir().expect("save directory");
    let (mut actor, _rx, mut io, _) = actor(&session, dir.path());
    actor.finish_check();
    assert!(actor.queued && !actor.slot_pending);
    actor.set_queued(false);
    actor.set_queued(true);

    actor.recheck();
    assert_eq!(actor.state, TorrentState::Checking);
    actor.set_queued(false);
    actor.restart_check();
    assert_only_fresh_queue_grant_dials(&mut actor, async |actor| {
        while actor.state == TorrentState::Checking {
            actor.on_io(tracker_registration::next_io(&mut io).await);
        }
    })
    .await;
}

#[tokio::test]
async fn an_unmanaged_magnet_keeps_running_after_its_check() {
    let session = session().await;
    let dir = tempfile::tempdir().expect("save directory");
    let (mut actor, _rx, _io, _) = actor(&session, dir.path());
    actor.slot_pending = false;
    actor.upgrade_peers = true;
    let queue = &session.shared.queue;
    let ih = actor.ctx.info_hash;
    queue.register(
        ih,
        actor.ctx.events.clone(),
        actor.queue_stats.subscribe(),
        actor.swarm_source.subscribe(),
    );
    assert!(
        queue
            .request(|ack| crate::queue_task::Msg::AutoManaged(ih, false, ack))
            .await
    );
    actor.set_queued(false);
    let generation = actor.queue_generation;

    actor.finish_check();

    assert_eq!(actor.state, TorrentState::Downloading);
    assert_eq!(actor.queue_generation, generation);
    assert!(!actor.queued && !actor.paused);
}

#[tokio::test]
async fn a_delayed_download_grant_cannot_release_a_resumed_download() {
    let session = session().await;
    let dir = tempfile::tempdir().expect("save directory");
    let (mut actor, _rx, _io, _) = actor(&session, dir.path());
    actor.finish_check();
    assert_eq!(actor.state, TorrentState::Downloading);
    assert_only_fresh_queue_grant_dials(&mut actor, async |actor| {
        actor.pause();
        actor.resume();
    })
    .await;
}

#[tokio::test]
async fn removal_waits_for_a_running_torrents_accepted_write_and_can_restore_it() {
    let session = Session::new(SessionConfig {
        disk_threads: 1,
        ..session_config()
    })
    .await
    .expect("offline session");
    let dir = tempfile::tempdir().expect("save directory");
    let payload = dir.path().join("payload");
    std::fs::write(&payload, []).expect("initial empty payload");
    let (mut actor, _rx, mut io, _) = actor(&session, dir.path());
    actor.set_queued(false);
    actor.set_state(TorrentState::Downloading);
    actor.lengths_ok = true;
    assert!(!actor.paused);

    let (entered, waiting) = oneshot::channel();
    let (release, blocked) = std::sync::mpsc::sync_channel(1);
    assert!(session.shared.disk.submit_maintenance(0, move || {
        let _ = entered.send(());
        let _ = blocked.recv();
    }));
    waiting.await.expect("disk worker at gate");
    actor.pieces.insert(0, PieceState::Writing);
    let permit = session.shared.store.reserve(1).await;
    actor.write_piece(0, vec![Bytes::from_static(b"x")], permit);

    let (reply, held) = oneshot::channel();
    actor.on_msg(TorrentMsg::PreparePayloadRemoval(reply)).await;
    assert!(actor.paused);
    assert!(!actor.user_paused);
    assert_eq!(std::fs::metadata(&payload).expect("payload").len(), 0);
    assert!(!actor.removal_ready());

    release.send(()).expect("release accepted write");
    while !actor.removal_ready() {
        let event = tokio::time::timeout(Duration::from_secs(5), io.recv())
            .await
            .expect("draining the disk job timed out")
            .expect("disk job result");
        actor.on_io(event);
    }
    let reject = async {
        let held = held.await.expect("removal guard").expect("drained storage");
        let storage = held.storage().expect("existing binding");
        let entry = storage
            .save_directory()
            .removal_entry_evidence(Path::new("payload"))
            .expect("capture payload")
            .expect("payload exists");
        assert_eq!(entry.len, 1);
        held.restore().await;
    };
    let (shutdown, ()) = tokio::join!(actor.hold_payload_for_removal(), reject);
    assert!(shutdown.is_none());
    assert!(!actor.paused && !actor.user_paused);
    assert_eq!(std::fs::read(payload).expect("drained payload"), b"x");

    let (reply, held) = oneshot::channel();
    actor.on_msg(TorrentMsg::PreparePayloadRemoval(reply)).await;
    assert!(actor.removal_ready());
    let cancel_cleanup = async {
        let held = held.await.expect("removal guard").expect("drained storage");
        drop(held.commit());
    };
    let (shutdown, ()) = tokio::join!(actor.hold_payload_for_removal(), cancel_cleanup);
    assert!(
        shutdown.is_some(),
        "published removal must stop even if cleanup is dropped"
    );
    assert!(actor.paused);
}

#[tokio::test]
async fn piece_map_marks_shared_boundaries_and_partial_pieces() {
    let session = session().await;
    let dir = tempfile::tempdir().expect("save directory");
    let piece_len = 2 * BLOCK_SIZE;
    // Piece 1 spans wanted and skipped files. Piece 2 belongs wholly to the skipped file.
    let file = |name: &'static str, length: u32| {
        OwnedValue::dict()
            .with("path", OwnedValue::List(vec![name.into()]))
            .with("length", i64::from(length))
    };
    let info = OwnedValue::dict()
        .with("name", "payload")
        .with("piece length", i64::from(piece_len))
        .with("pieces", vec![0_u8; 100])
        .with(
            "files",
            OwnedValue::List(vec![
                file("wanted-a", piece_len + BLOCK_SIZE),
                file("skipped", piece_len + BLOCK_SIZE),
                file("wanted-b", 2 * piece_len),
            ]),
        );
    let bytes = OwnedValue::dict().with("info", info).to_bytes();
    let meta = Arc::new(Metainfo::from_bytes(&bytes).expect("multi-file metainfo"));
    let (mut actor, _, _, _) = actor_with_metainfo(&session, dir.path(), meta);
    actor.file_prio[1] = nt_picker::Priority::Skip;
    actor.apply_piece_priorities();
    actor.picker.set_have(PieceIndex(0));
    assert_eq!(
        actor.picker.on_block_received(BlockRef {
            piece: PieceIndex(1),
            offset: 0,
            len: BLOCK_SIZE,
        }),
        nt_picker::BlockOutcome::Accepted
    );
    let requested = PieceIndex(4);
    let mut availability = Bitfield::new(5);
    availability.set(requested.0);
    actor.picker.add_peer_bitfield(&availability);
    let mut requests = Vec::new();
    actor
        .picker
        .pick(PeerKey(1), &availability, 1, &mut requests);
    assert_eq!(requests.len(), 1);

    let (reply, result) = oneshot::channel();
    actor.on_detail(
        DetailInclude {
            pieces: true,
            ..Default::default()
        },
        0,
        reply,
    );
    let (detail, _) = result.await.expect("detail");
    let map = detail.pieces.expect("piece map");
    assert_eq!(map.piece_count, 5);
    let unpack = |i: usize| (map.packed[i / 4] >> (2 * (i % 4))) & 3;
    assert_eq!((0..5).map(unpack).collect::<Vec<_>>(), [1, 2, 3, 0, 2]);
    assert_eq!(map.packed, [0b0011_1001, 0b0000_0010]);

    let (reply, result) = oneshot::channel();
    actor.on_detail(DetailInclude::default(), 0, reply);
    assert!(result.await.expect("detail").0.pieces.is_none());
}

fn metainfo() -> Arc<Metainfo> {
    let info = OwnedValue::dict()
        .with("name", "payload")
        .with("length", 1)
        .with("piece length", 16384)
        .with("pieces", nt_hash::sha1(b"x").0.to_vec());
    let encoded = OwnedValue::dict().with("info", info).to_bytes();
    Arc::new(Metainfo::from_bytes(&encoded).expect("test metainfo"))
}

pub(super) fn session_config() -> SessionConfig {
    SessionConfig {
        listen_addr: None,
        enable_trackers: false,
        enable_dht: false,
        enable_portmap: false,
        utp: UtpPolicy::Disabled,
        ..SessionConfig::default()
    }
}

async fn session() -> Session {
    Session::new(session_config())
        .await
        .expect("session without listeners")
}

fn actor(
    session: &Session,
    dir: &Path,
) -> (
    Actor,
    mpsc::Receiver<TorrentMsg>,
    mpsc::UnboundedReceiver<IoEvent>,
    watch::Receiver<TorrentStats>,
) {
    actor_with_metainfo(session, dir, metainfo())
}

pub(super) fn actor_with_metainfo(
    session: &Session,
    dir: &Path,
    meta: Arc<Metainfo>,
) -> (
    Actor,
    mpsc::Receiver<TorrentMsg>,
    mpsc::UnboundedReceiver<IoEvent>,
    watch::Receiver<TorrentStats>,
) {
    let shared = &session.shared;
    let ih = meta.info_hash.wire_id();
    let symlinks = SymlinkPolicy::Skip;
    let preallocation = shared.cfg.preallocation;
    let root = SaveDirectory::open(dir).expect("save directory");
    let prepared = layout_for(&meta, symlinks)
        .expect("layout")
        .output_path_keys_in(&root)
        .expect("bound layout");
    let storage = shared.bound_storage(prepared, preallocation);
    let stat = stat_fn(&storage);
    let (guard, released) = shared.output_guard(ih);
    let (selection, selective) = shared.selective(ih, Arc::clone(&storage));
    let bound = Bound {
        storage,
        guard: Arc::clone(&guard),
    };
    let storage = Arc::new(crate::guard::GuardedStorage::new(selective, guard));
    let (tx, rx) = mpsc::channel(8);
    shared
        .register(meta.info_hash, tx.clone())
        .expect("register");
    let (stats_tx, stats_rx) = watch::channel(TorrentStats::new(TorrentState::Checking, 1, 1));
    let (meta_tx, _) = watch::channel(Some(Arc::clone(&meta)));
    let (mut actor, io_rx, _) = make_actor(
        Arc::clone(shared),
        Origin::Torrent {
            meta,
            storage,
            released,
            stat,
            selection,
            bound,
            preallocation,
            symlinks,
            initial_priorities: None,
            tracker_override: None,
            defer_check_for_move: false,
            start_paused: false,
            allowed_save_root: None,
            binding: crate::session::SaveBinding::Ready(resume::save_volume(&root, dir).unwrap()),
            output_mutations: None,
        },
        dir.to_path_buf(),
        tx,
        stats_tx,
        meta_tx,
    );
    actor.save_volume = Some(resume::save_volume(&root, dir).unwrap());
    actor.start_binding = None;
    (actor, rx, io_rx, stats_rx)
}

#[tokio::test]
async fn metadata_arriving_during_a_staged_move_binds_only_the_selected_root() {
    let session = session().await;
    for saved in [false, true] {
        let origin = tempfile::tempdir().expect("origin");
        let destination = tempfile::tempdir().expect("destination");
        let meta = metainfo();
        let wire_id = meta.info_hash.wire_id();
        let magnet =
            Magnet::parse(&format!("magnet:?xt=urn:btih:{}", wire_id.to_hex())).expect("magnet");
        let shared = &session.shared;
        let placeholder = Arc::new(nt_storage::FileStorage::new(
            origin.path().to_path_buf(),
            nt_storage::StorageLayout::new(Vec::new(), 1).expect("empty layout"),
            Arc::clone(&shared.files),
        ));
        let (output, mut checked_root) = oneshot::channel();
        let (tx, rx) = mpsc::channel(8);
        shared
            .register(meta.info_hash, tx.clone())
            .expect("register");
        let mut stats = TorrentStats::new(TorrentState::FetchingMetadata, 0, 0);
        stats.added_at = Some(1_700_000_000);
        let (stats_tx, stats_rx) = watch::channel(stats);
        let (meta_tx, mut bound_meta) = watch::channel(None);
        let (actor, io, _) = make_actor(
            Arc::clone(shared),
            Origin::Magnet {
                magnet,
                placeholder,
                preallocation: Preallocation::Sparse,
                symlinks: SymlinkPolicy::Skip,
                output_check: Some(Box::new(move |_, root| {
                    let worker = std::thread::current().name().map(str::to_owned);
                    let _ = output.send((root.to_path_buf(), worker));
                    Ok(())
                })),
                allowed_save_root: None,
                save_location: Default::default(),
                file_priorities: Vec::new(),
                select_files_before_download: false,
                confirmed_magnet_start_paused: None,
                defer_check_for_move: false,
                tracker_override: None,
                pending_added_at: None,
                output_mutations: None,
            },
            origin.path().to_path_buf(),
            tx.clone(),
            stats_tx,
            meta_tx,
        );
        let events = actor.ctx.io.clone();
        let task = tokio::spawn(actor.run(rx, io));
        let (ready, prepared) = oneshot::channel();
        let (reply, completed) = oneshot::channel();
        tx.send(TorrentMsg::MoveStorage {
            dir: destination.path().to_path_buf(),
            allowed_save_root: None,
            before_metadata: true,
            destination: Some(crate::capture_save_location(destination.path(), None)),
            approval: Some(MoveApproval {
                ready,
                recovery: None,
                pinned: None,
            }),
            reply,
        })
        .await
        .expect("send move");
        let (decision, _) = prepared.await.expect("prepared move");
        let info = meta.raw_info_bytes();
        let sha1 = nt_hash::sha1(&info);
        let sha256 = nt_hash::sha256(&info);
        events
            .send(IoEvent::SavedMetadata {
                info: Some((info, sha1, sha256)),
                added_at: Some(1_700_000_001),
            })
            .expect("deliver verified metainfo");
        assert!(
            tokio::time::timeout(Duration::from_millis(100), &mut checked_root)
                .await
                .is_err(),
            "metadata bound while the saved path was still undecided"
        );
        decision.send(saved).expect("send save result");
        completed
            .await
            .expect("move completion")
            .expect("move settled");
        let (root, worker) = checked_root.await.expect("output check");
        assert!(
            worker
                .as_deref()
                .is_some_and(|name| name.starts_with("nt-disk-")),
            "output check ran on {worker:?}"
        );
        assert_eq!(
            root,
            if saved {
                destination.path()
            } else {
                origin.path()
            }
        );
        bound_meta
            .changed()
            .await
            .expect("magnet bound its storage");
        let available = if saved {
            origin.path()
        } else {
            destination.path()
        };
        let root = SaveDirectory::open(available).expect("available root");
        let layout = layout_for(&meta, SymlinkPolicy::Skip).expect("layout");
        let prepared = layout.output_path_keys_in(&root).expect("output keys");
        let keys: Vec<_> = prepared.keys().cloned().collect();
        let other = Id20([0x42; 20]);
        shared
            .reserve_outputs(other, &keys)
            .expect("the other root stays available");
        shared.release_outputs(&other);
        let (reply, stopped) = oneshot::channel();
        tx.send(TorrentMsg::Shutdown(ShutdownRequest::Plain(reply)))
            .await
            .expect("send shutdown");
        stopped
            .await
            .expect("shutdown response")
            .expect("shutdown succeeded");
        task.await.expect("join actor");
        assert_eq!(stats_rx.borrow().added_at, Some(1_700_000_000));
    }
}

#[tokio::test]
async fn same_root_magnet_move_does_not_allocate_on_the_replacement_volume() {
    static ALLOCATIONS: AtomicU64 = AtomicU64::new(0);

    let state = tempfile::tempdir().unwrap();
    let session = Session::new(SessionConfig {
        state_dir: Some(state.path().into()),
        test_full_allocator: Some(|file, length| {
            ALLOCATIONS.fetch_add(1, Ordering::Relaxed);
            file.set_len(length)
        }),
        ..session_config()
    })
    .await
    .unwrap();
    let root = tempfile::tempdir().unwrap();
    let save_path = root.path().canonicalize().unwrap().join("mount");
    let meta = metainfo();
    let wire_id = meta.info_hash.wire_id();
    let magnet = Magnet::parse(&format!("magnet:?xt=urn:btih:{}", wire_id.to_hex())).unwrap();
    let (parent_volume, _) = crate::capture_save_location(root.path(), None).unwrap();
    let removed_volume = match parent_volume {
        SaveVolume::UnixMount(_) | SaveVolume::Unix(_) => SaveVolume::UnixMount(save_path.clone()),
        SaveVolume::Windows(serial) => SaveVolume::Windows(serial ^ 1),
    };
    let placeholder = Arc::new(nt_storage::FileStorage::new(
        save_path.clone(),
        nt_storage::StorageLayout::new(Vec::new(), 1).unwrap(),
        Arc::clone(&session.shared.files),
    ));
    let (tx, rx) = mpsc::channel(8);
    session.shared.register(meta.info_hash, tx.clone()).unwrap();
    let (stats_tx, mut stats) =
        watch::channel(TorrentStats::new(TorrentState::FetchingMetadata, 0, 0));
    let (meta_tx, _) = watch::channel(None);
    let (actor, io, _) = make_actor(
        Arc::clone(&session.shared),
        Origin::Magnet {
            magnet,
            placeholder,
            preallocation: Preallocation::Full,
            symlinks: SymlinkPolicy::Skip,
            output_check: None,
            allowed_save_root: None,
            save_location: SaveLocation::Library {
                volume: Some(removed_volume),
                create_missing: false,
            },
            file_priorities: Vec::new(),
            select_files_before_download: false,
            confirmed_magnet_start_paused: None,
            defer_check_for_move: false,
            tracker_override: None,
            pending_added_at: None,
            output_mutations: None,
        },
        save_path.clone(),
        tx.clone(),
        stats_tx,
        meta_tx,
    );
    let events = actor.ctx.io.clone();
    let task = tokio::spawn(actor.run(rx, io));

    // The path now names an empty mount point on the system disk.
    std::fs::create_dir(&save_path).unwrap();
    let (ready, prepared) = oneshot::channel();
    let (reply, completed) = oneshot::channel();
    tx.send(TorrentMsg::MoveStorage {
        dir: save_path.clone(),
        allowed_save_root: None,
        before_metadata: true,
        destination: Some(crate::capture_save_location(&save_path, None)),
        approval: Some(MoveApproval {
            ready,
            recovery: None,
            pinned: None,
        }),
        reply,
    })
    .await
    .unwrap();
    let (decision, _) = prepared.await.unwrap();
    decision.send(true).unwrap();
    completed.await.unwrap().unwrap();

    let info = meta.raw_info_bytes();
    let sha1 = nt_hash::sha1(&info);
    let sha256 = nt_hash::sha256(&info);
    events
        .send(IoEvent::SavedMetadata {
            info: Some((info, sha1, sha256)),
            added_at: None,
        })
        .unwrap();
    let settled = tokio::time::timeout(
        Duration::from_secs(10),
        stats.wait_for(|s| matches!(s.state, TorrentState::Error | TorrentState::Downloading)),
    )
    .await
    .unwrap()
    .unwrap()
    .clone();
    assert_eq!(ALLOCATIONS.load(Ordering::Relaxed), 0);
    assert_eq!(settled.state, TorrentState::Error, "{settled:?}");
    let error = settled.error.unwrap();
    assert!(error.contains("different volume"), "{error}");
    assert_eq!(std::fs::read_dir(&save_path).unwrap().count(), 0);
    let (reply, stopped) = oneshot::channel();
    tx.send(TorrentMsg::Shutdown(ShutdownRequest::Plain(reply)))
        .await
        .unwrap();
    stopped.await.unwrap().unwrap();
    task.await.unwrap();
}

fn rates(stats: &watch::Receiver<TorrentStats>) -> (u64, u64) {
    let stats = stats.borrow();
    (stats.download_rate, stats.upload_rate)
}

pub(super) fn spawn_peer_without_transport(actor: &mut Actor) -> u32 {
    let permit = actor.shared.admission.try_conn().expect("peer slot");
    // The empty transport plan reports Disconnected without opening a socket.
    actor.spawn_peer(
        SocketAddr::from(([127, 0, 0, 1], 1)),
        Conn::Outgoing {
            swarm_id: actor.ctx.info_hash,
            plaintext_only: true,
            order: [None, None],
        },
        permit,
        None,
    )
}

fn connect_peer(actor: &mut Actor, peer_id: u8) -> u32 {
    let key = spawn_peer_without_transport(actor);
    actor.on_peer(
        key,
        PeerEvent::Connected {
            peer_id: Id20([peer_id; 20]),
            swarm_id: actor.ctx.info_hash,
            encrypted: false,
            fell_back: false,
            transport: TransportKind::Tcp,
            transport_fell_back: false,
        },
    );
    key
}

#[tokio::test]
async fn incoming_handshake_finishing_after_a_filter_reload_is_dropped() {
    let session = session().await;
    let dir = tempfile::tempdir().expect("save directory");
    let (mut actor, _, _, _) = actor(&session, dir.path());
    actor.state = TorrentState::Downloading;
    actor.paused = false;
    actor.queued = false;

    // The connection passed the accept-time filter check; its handshake is still in flight.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("listener");
    let client = tokio::net::TcpStream::connect(listener.local_addr().expect("addr"))
        .await
        .expect("connect");
    let (server, addr) = listener.accept().await.expect("accept");
    let permit = actor.shared.admission.try_conn().expect("conn permit");
    let ip = addr.ip();

    // The filter is reloaded to block the peer before the handshake reaches the actor.
    let filter = nt_net::ipfilter::IpFilter::from_ranges([(ip, ip)]).expect("filter");
    session.set_ip_filter(filter);
    assert!(session.shared.ip_filter.snapshot().is_blocked(ip));

    actor.on_incoming(crate::torrent::Incoming {
        cancel: tokio_util::sync::CancellationToken::new(),
        stream: crate::transport::Transport::Tcp(server),
        addr,
        remote: nt_wire::Handshake {
            reserved: nt_wire::Reserved([0; 8]),
            info_hash: actor.ctx.info_hash,
            peer_id: Id20([7; 20]),
        },
        buf: bytes::BytesMut::new(),
        crypto: Box::new(crate::crypt::Crypto::plain()),
        permit,
    });
    assert!(
        actor.peers.is_empty(),
        "a now-blocked peer must not be added"
    );
    drop(client);
}

#[tokio::test]
async fn pause_acknowledges_before_withdrawing_peer_bitfields() {
    let session = session().await;
    let dir = tempfile::tempdir().expect("save directory");
    let (mut actor, _, _, stats) = actor(&session, dir.path());
    actor.state = TorrentState::Downloading;
    actor.paused = false;
    actor.queued = false;
    let first = connect_peer(&mut actor, 1);
    let second = connect_peer(&mut actor, 2);
    for key in [first, second] {
        actor.on_peer(key, PeerEvent::Bitfield(Bitfield::full(1)));
    }
    actor.publish();
    assert_eq!(stats.borrow().desired_available, 1);

    let (reply, mut ack) = oneshot::channel();
    actor.on_msg(TorrentMsg::Control(Ctl::Pause, reply)).await;
    ack.try_recv().expect("pause acknowledged");
    assert!(actor.peers[&first].closing && actor.peers[&second].closing);
    assert_eq!(stats.borrow().desired_available, 0);
    assert_eq!(actor.picker.availability(PieceIndex(0)), 2);

    // Resuming before disconnects arrive must not expose the closing swarm's offers.
    actor.resume();
    actor.set_queued(false);
    assert_eq!(stats.borrow().desired_available, 0);
    actor.on_peer(first, PeerEvent::Disconnected);
    assert_eq!(actor.picker.availability(PieceIndex(0)), 1);
    let current = connect_peer(&mut actor, 3);
    actor.on_peer(current, PeerEvent::Have(0));
    actor.on_peer(second, PeerEvent::Disconnected);
    actor.publish();
    assert_eq!(actor.picker.availability(PieceIndex(0)), 1);
    assert_eq!(stats.borrow().desired_available, 1);
}

#[tokio::test]
async fn recheck_defers_peer_bitfield_withdrawal() {
    let session = session().await;
    let dir = tempfile::tempdir().expect("save directory");
    let (mut actor, _, _, stats) = actor(&session, dir.path());
    actor.state = TorrentState::Downloading;
    actor.paused = false;
    actor.queued = false;
    let first = connect_peer(&mut actor, 1);
    let second = connect_peer(&mut actor, 2);
    for key in [first, second] {
        actor.on_peer(key, PeerEvent::Bitfield(Bitfield::full(1)));
    }

    let (reply, mut ack) = oneshot::channel();
    actor.on_msg(TorrentMsg::Control(Ctl::Recheck, reply)).await;
    ack.try_recv().expect("recheck acknowledged");
    assert!(actor.peers[&first].closing && actor.peers[&second].closing);
    assert_eq!(stats.borrow().state, TorrentState::Checking);
    assert_eq!(stats.borrow().desired_available, 0);
    assert_eq!(actor.picker.availability(PieceIndex(0)), 2);

    actor.on_peer(first, PeerEvent::Disconnected);
    assert_eq!(actor.picker.availability(PieceIndex(0)), 1);
    actor.on_peer(second, PeerEvent::Disconnected);
    assert_eq!(actor.picker.availability(PieceIndex(0)), 0);
}

#[tokio::test]
async fn redundant_peer_cleanup_defers_peer_bitfield_withdrawal() {
    let session = session().await;
    let dir = tempfile::tempdir().expect("save directory");
    let (mut actor, _, _, _) = actor(&session, dir.path());
    actor.mark_checked_piece(0);
    actor.state = TorrentState::Seeding;
    actor.paused = false;
    let first = connect_peer(&mut actor, 1);
    let second = connect_peer(&mut actor, 2);
    let leecher = connect_peer(&mut actor, 3);
    for key in [first, second] {
        actor.on_peer(key, PeerEvent::Bitfield(Bitfield::full(1)));
    }
    actor.on_peer(leecher, PeerEvent::HaveNone);
    actor.queue_stats.set_seeding(true);
    let seeding_since = actor.queue_stats.seeding_since().expect("seeding");

    actor.close_redundant(seeding_since + REDUNDANT_GRACE);
    assert!(actor.peers[&first].closing && actor.peers[&second].closing);
    assert!(!actor.peers[&leecher].closing);
    assert_eq!(actor.picker.availability(PieceIndex(0)), 2);

    actor.on_peer(first, PeerEvent::Disconnected);
    assert_eq!(actor.picker.availability(PieceIndex(0)), 1);
    actor.on_peer(second, PeerEvent::Disconnected);
    assert_eq!(actor.picker.availability(PieceIndex(0)), 0);
    assert_eq!(actor.picker.peer_count(), 1);
}

#[tokio::test]
async fn http_seed_serves_the_picker_without_inflating_desired_available() {
    let session = session().await;
    let dir = tempfile::tempdir().expect("save directory");
    let (mut actor, _, _, stats) = actor(&session, dir.path());
    actor.state = TorrentState::Downloading;
    actor.paused = false;
    actor.web = web::Web::new(vec!["https://seed.example/payload".into()]);
    let web_key = actor.next_key;
    actor.web_tick(super::maintenance::now());
    assert_eq!(actor.web.active(), 1);
    assert_eq!(actor.picker.availability(PieceIndex(0)), 1);

    let peer = connect_peer(&mut actor, 1);
    actor.on_peer(peer, PeerEvent::HaveNone);
    actor.publish();
    assert_eq!(stats.borrow().peers, 1);
    assert_eq!(stats.borrow().desired_available, 0);
    actor.on_peer(peer, PeerEvent::Have(0));
    actor.publish();
    assert_eq!(stats.borrow().desired_available, 1);
    actor.on_peer(peer, PeerEvent::DontHave(0));
    assert_eq!(actor.desired_available(), 0);
    assert_eq!(actor.picker.availability(PieceIndex(0)), 1);

    let seed = connect_peer(&mut actor, 2);
    actor.on_peer(seed, PeerEvent::HaveAll);
    assert_eq!(actor.desired_available(), 1);
    actor.on_web(web_key, WebEvent::Ended(WebEnd::Closed));
    assert_eq!(actor.picker.availability(PieceIndex(0)), 1);
    assert_eq!(actor.desired_available(), 1);
    actor.on_peer(seed, PeerEvent::Disconnected);
    assert_eq!(actor.picker.availability(PieceIndex(0)), 0);
    assert_eq!(actor.desired_available(), 0);
}

#[tokio::test]
async fn wanted_byte_counters_follow_selection_checks_and_short_pieces() {
    let piece = i64::from(BLOCK_SIZE);
    let file = |name, length| {
        OwnedValue::dict()
            .with("path", vec![OwnedValue::from(name)])
            .with("length", length)
    };
    let info = OwnedValue::dict()
        .with("name", "selected")
        .with("piece length", piece)
        .with("pieces", vec![0_u8; 80])
        .with(
            "files",
            vec![file("a.bin", piece + 1), file("b.bin", 2 * piece + 5)],
        );
    let encoded = OwnedValue::dict().with("info", info).to_bytes();
    let meta = Arc::new(Metainfo::from_bytes(&encoded).expect("multi-file metainfo"));
    let session = session().await;
    let dir = tempfile::tempdir().expect("save directory");
    let (mut actor, _, _, published) = actor_with_metainfo(&session, dir.path(), meta);
    let stats = |actor: &Actor| {
        let s = actor.stats_snapshot(super::maintenance::now());
        (s.wanted_bytes, s.wanted_verified_bytes, s.verified_bytes)
    };
    let piece = u64::from(BLOCK_SIZE);
    assert_eq!(stats(&actor), (3 * piece + 6, 0, 0));

    actor.file_prio[1] = Priority::Skip;
    actor.apply_piece_priorities();
    actor.mark_checked_piece(1);
    actor.mark_checked_piece(2);
    assert_eq!(stats(&actor), (2 * piece, piece, 2 * piece));

    actor.state = TorrentState::Downloading;
    actor.paused = false;
    let mut keys = Vec::new();
    for (i, offered) in [&[0, 1, 3][..], &[0][..]].into_iter().enumerate() {
        let key = connect_peer(&mut actor, i as u8);
        keys.push(key);
        let mut bitfield = Bitfield::new(4);
        for &piece in offered {
            bitfield.set(piece);
        }
        actor.on_peer(key, PeerEvent::Bitfield(bitfield));
    }
    // Both peers offer piece 0. Piece 1 is already verified and piece 3 is skipped.
    actor.publish();
    assert_eq!(published.borrow().desired_available, piece);
    actor.on_peer(keys[0], PeerEvent::DontHave(0));
    assert_eq!(actor.desired_available(), piece);
    actor.mark_closing(keys[1]);
    assert_eq!(actor.desired_available(), 0);
    actor.on_peer(keys[1], PeerEvent::Have(3));
    actor.drop_peer(keys[1], false, false);
    assert_eq!(actor.picker.peer_count(), 1);
    assert_eq!(actor.desired_available(), 0);
    actor.on_peer(keys[0], PeerEvent::Have(0));
    assert_eq!(actor.desired_available(), piece);
    actor.paused = true;
    assert_eq!(actor.desired_available(), 0);

    actor.file_prio = vec![Priority::Skip, Priority::Normal];
    actor.apply_piece_priorities();
    assert_eq!(stats(&actor), (2 * piece + 6, 2 * piece, 2 * piece));
    actor.paused = false;
    assert_eq!(actor.desired_available(), 6);
    actor.mark_checked_piece(1); // The same verified piece cannot count twice.
    actor.mark_checked_piece(3);
    assert_eq!(stats(&actor), (2 * piece + 6, 2 * piece + 6, 2 * piece + 6));
    assert_eq!(actor.desired_available(), 0);

    actor.picker = make_picker(&actor.ctx);
    actor.apply_piece_priorities();
    assert_eq!(stats(&actor), (2 * piece + 6, 0, 0));
}

#[tokio::test(start_paused = true)]
async fn rate_samples_use_elapsed_time_and_survive_state_publications() {
    let session = session().await;
    let dir = tempfile::tempdir().expect("save directory");
    let (mut actor, _, _, stats) = actor(&session, dir.path());
    let start = tokio::time::Instant::now().into_std();
    actor.ctx.downloaded.store(600, Ordering::Relaxed);
    actor.ctx.uploaded.store(300, Ordering::Relaxed);
    actor.publish_tick(start);
    assert_eq!(rates(&stats), (0, 0));

    let first = start + Duration::from_millis(750);
    actor.publish_tick(first);
    assert_eq!(rates(&stats), (800, 400));
    actor.publish();
    actor.publish();
    assert_eq!(rates(&stats), (800, 400));

    actor.ctx.downloaded.store(800, Ordering::Relaxed);
    actor.ctx.uploaded.store(700, Ordering::Relaxed);
    actor.publish();
    actor.publish_tick(first + Duration::from_millis(249));
    assert_eq!(rates(&stats), (800, 400));
    assert_eq!(stats.borrow().uploaded, 700);

    let second = first + Duration::from_millis(500);
    actor.publish_tick(second);
    assert_eq!(rates(&stats), (400, 800));
    actor.publish_tick(second + Duration::from_secs(1));
    assert_eq!(rates(&stats), (0, 0));
    let quiet = second + Duration::from_secs(10);
    actor.publish_tick(quiet);
    actor.ctx.downloaded.store(875, Ordering::Relaxed);
    actor.ctx.uploaded.store(850, Ordering::Relaxed);
    actor.publish_tick(quiet + Duration::from_millis(250));
    assert_eq!(rates(&stats), (300, 600));
}

#[tokio::test(start_paused = true)]
async fn last_peer_disconnect_publishes_zero_rates_and_final_totals_before_the_tick() {
    let session = session().await;
    let dir = tempfile::tempdir().expect("save directory");
    let (mut actor, mut rx, _io_rx, mut stats) = actor(&session, dir.path());
    let ih = actor.ctx.info_hash;
    let key = spawn_peer_without_transport(&mut actor);
    actor.on_peer(
        key,
        PeerEvent::Connected {
            peer_id: crate::generate_peer_id(),
            swarm_id: ih,
            encrypted: false,
            fell_back: false,
            transport: TransportKind::Tcp,
            transport_fell_back: false,
        },
    );
    actor.ctx.downloaded.store(700, Ordering::Relaxed);
    actor.ctx.uploaded.store(500, Ordering::Relaxed);
    let now = tokio::time::Instant::now().into_std();
    actor.publish_tick(now + Duration::from_secs(1));
    assert_eq!(stats.borrow_and_update().peers, 1);
    assert_eq!(rates(&stats), (700, 500));

    actor.ctx.downloaded.store(740, Ordering::Relaxed);
    actor.ctx.uploaded.store(520, Ordering::Relaxed);
    actor
        .on_msg(rx.recv().await.expect("peer disconnected"))
        .await;
    assert!(stats.has_changed().expect("actor still alive"));
    let snapshot = stats.borrow_and_update().clone();
    assert_eq!(snapshot.peers, 0);
    assert_eq!((snapshot.downloaded, snapshot.uploaded), (740, 520));
    assert_eq!(
        (snapshot.total_downloaded, snapshot.total_uploaded),
        (740, 520)
    );
    assert_eq!(rates(&stats), (0, 0));

    actor.publish_tick(now + Duration::from_secs(2));
    assert_eq!(rates(&stats), (0, 0));
}

#[tokio::test]
async fn payload_activity_ignores_polling_and_counter_resets() {
    let session = session().await;
    let dir = tempfile::tempdir().expect("save directory");
    let (mut actor, _, _, stats) = actor(&session, dir.path());
    for (time, down, up, expected) in [
        (100, 0, 0, None),
        (101, 600, 0, Some(101)),
        (102, 600, 0, Some(101)),
        (103, 600, 300, Some(103)),
        (104, 0, 0, Some(103)),
        (105, 10, 0, Some(105)),
        (106, 0, 1, Some(106)),
        (107, u64::MAX, 1, Some(107)),
        (108, u64::MAX, 2, Some(108)),
    ] {
        actor.note_activity(down, up, time);
        actor.publish();
        assert_eq!(stats.borrow().last_activity, expected, "sample at {time}");
    }
}

#[tokio::test]
async fn failed_dial_keeps_the_periodic_publication() {
    let session = session().await;
    let dir = tempfile::tempdir().expect("save directory");
    let (mut actor, mut rx, _io_rx, mut stats) = actor(&session, dir.path());
    spawn_peer_without_transport(&mut actor);
    actor.on_tick(super::maintenance::now());
    assert_eq!(stats.borrow_and_update().connecting, 1);
    actor.on_msg(rx.recv().await.expect("dial failed")).await;
    assert!(!stats.has_changed().expect("actor still alive"));
    actor.on_tick(super::maintenance::now());
    assert_eq!(stats.borrow_and_update().connecting, 0);
}

#[tokio::test]
async fn verified_download_notifies_tracker_once_before_the_tick() {
    let session = session().await;
    let (trackers, mut completed) = Trackers::capture_completions();
    session.shared.network.send_modify(|current| {
        Arc::get_mut(current.as_mut().expect("offline network"))
            .expect("no socket tasks")
            .trackers = Some(trackers);
    });
    let dir = tempfile::tempdir().expect("save directory");
    let (mut actor, _rx, _io_rx, _) = actor(&session, dir.path());
    let ih = actor.ctx.info_hash;
    actor.set_queued(false);
    actor.set_state(TorrentState::Downloading);
    actor.start_trackers();
    assert_eq!(completed(ih), 0);

    actor.picker.set_have(PieceIndex(0));
    actor.on_complete();
    assert_eq!(completed(ih), 1);
    assert_eq!(actor.ctl_tx.borrow().left, 0);
    actor.lengths_ok = true;
    actor.on_complete();
    actor.on_tick(super::maintenance::now());
    assert_eq!(completed(ih), 0);
}

#[tokio::test]
async fn private_magnet_reregisters_trackers_after_binding_returns_during_check() {
    let session = session().await;
    let (trackers, mut old_registration) = Trackers::capture_registrations();
    session.shared.network.send_modify(|current| {
        Arc::get_mut(current.as_mut().expect("offline network"))
            .expect("no socket tasks")
            .trackers = Some(trackers);
    });
    let dir = tempfile::tempdir().unwrap();
    let (mut actor, _rx, _io_rx, _) = actor(&session, dir.path());
    actor.set_queued(false);
    actor.set_state(TorrentState::FetchingMetadata);
    actor.start_trackers();
    assert!(old_registration().is_some());

    // Metadata arrived before the old network disappeared.
    actor.private = true;
    actor.upgrade_peers = true;
    actor.set_state(TorrentState::Checking);
    actor.replace_network(None);
    let tiers = vec![vec!["https://edited.example/announce".to_owned()]];
    actor
        .replace_trackers(tiers.clone())
        .await
        .expect("offline edit");

    let (trackers, mut new_registration) = Trackers::capture_registrations();
    session.shared.network.send_modify(|current| {
        Arc::get_mut(current.as_mut().expect("offline network"))
            .expect("old network released by the actor")
            .trackers = Some(trackers);
    });
    actor.replace_network(session.shared.network());
    assert!(new_registration().is_none());

    actor.finish_check();
    assert!(actor.queued && new_registration().is_none());
    actor.set_queued(false);
    let restored = new_registration().expect("private magnet resumes tracker discovery");
    assert_eq!(restored.info_hash, actor.swarm_hash);
    assert_eq!(*restored.tiers.borrow(), (actor.tracker_epoch, tiers));
    actor.start_trackers();
    assert!(new_registration().is_none());
}

#[tokio::test]
async fn found_complete_check_releases_the_download_share_before_the_tick() {
    let session = session().await;
    let dir = tempfile::tempdir().expect("save directory");
    let (mut actor, _rx, _io_rx, stats) = actor(&session, dir.path());
    // A check of a running torrent does not hand its slot back to the queue.
    actor.set_queued(false);
    actor.slot_pending = false;
    assert_eq!(session.shared.downloading_count(), 1);

    actor.picker.set_have(PieceIndex(0));
    actor.lengths_ok = true;
    actor.finish_check();
    assert_eq!(stats.borrow().state, TorrentState::Seeding);
    assert_eq!(session.shared.downloading_count(), 0);
}

#[tokio::test]
async fn changed_reports_watch_closure_after_shutdown() {
    let session = session().await;
    let dir = tempfile::tempdir().expect("save directory");
    let mut handle = session
        .add_shared_torrent_async_with_options(
            metainfo(),
            dir.path(),
            crate::AddTorrentOptions::default(),
        )
        .await
        .expect("add torrent");
    handle.shutdown().await;
    // A final unseen publication may still be available after shutdown.
    let changed = tokio::time::timeout(Duration::from_secs(1), async {
        while handle.changed().await {}
    })
    .await;
    assert!(changed.is_ok(), "stats watch stayed open");
}

mod maintenance;

#[tokio::test(start_paused = true)]
async fn completion_and_last_upload_wake_the_queue_after_actor_publication() {
    use crate::queue_task::Msg;

    let session = session().await;
    let dir = tempfile::tempdir().expect("save directory");
    let (mut actor, mut rx, _io, stats) = actor(&session, dir.path());
    let ih = actor.ctx.info_hash;
    let queue = session.shared.queue.clone();
    actor.set_queued(false);
    actor.set_state(TorrentState::Downloading);
    actor.publish();
    queue.register(
        ih,
        actor.ctx.events.clone(),
        actor.queue_stats.subscribe(),
        actor.swarm_source.subscribe(),
    );
    assert!(
        queue
            .request(|ack| Msg::ShareRatio(ih, Some(1.0), ack))
            .await
    );
    assert_eq!(
        queue.view(&ih).expect("registered download").position,
        Some(0)
    );
    let start = tokio::time::Instant::now();

    actor.mark_checked_piece(0);
    actor.lengths_ok = true;
    actor.on_complete();
    assert_eq!(stats.borrow().state, TorrentState::Seeding);
    // Let the real queue process its notification with the paused clock held in place.
    for _ in 0..10 {
        tokio::task::yield_now().await;
    }
    assert_eq!(queue.view(&ih).expect("registered seed").position, None);

    let key = spawn_peer_without_transport(&mut actor);
    actor.on_peer(
        key,
        PeerEvent::Connected {
            peer_id: crate::generate_peer_id(),
            swarm_id: ih,
            encrypted: false,
            fell_back: false,
            transport: TransportKind::Tcp,
            transport_fell_back: false,
        },
    );
    actor.ctx.uploaded.store(1, Ordering::Relaxed);
    actor.on_peer(key, PeerEvent::Disconnected);
    assert_eq!(stats.borrow().total_uploaded, 1);
    let mut paused = false;
    for _ in 0..10 {
        tokio::task::yield_now().await;
        while let Ok(msg) = rx.try_recv() {
            if matches!(msg, TorrentMsg::Control(Ctl::PauseForSeedingGoal, _)) {
                paused = true;
                actor.on_msg(msg).await;
            }
        }
    }
    assert!(paused, "last upload did not wake the ratio goal");
    assert_eq!(stats.borrow().state, TorrentState::Paused);
    assert!(stats.borrow().seeding_goal_reached);
    actor.resume();
    assert!(!stats.borrow().seeding_goal_reached);
    actor.pause();
    assert_eq!(stats.borrow().state, TorrentState::Paused);
    assert!(!stats.borrow().seeding_goal_reached);
    assert_eq!(tokio::time::Instant::now(), start);
    drop(actor);
    queue.close().await;
}
