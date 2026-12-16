use std::fs;
use std::path::Path;

use nt_bencode::OwnedValue;
use nt_core::BLOCK_SIZE;
use nt_metainfo::Metainfo;
use tokio::sync::mpsc;

use super::*;
use crate::Session;
use crate::torrent::StreamCmd;
use crate::torrent::tests::{actor_with_metainfo, session_config};

fn boundary(session: &Session, dir: &Path) -> (Actor, mpsc::UnboundedReceiver<IoEvent>) {
    let file = |name| {
        OwnedValue::dict()
            .with("path", vec![OwnedValue::from(name)])
            .with("length", 3)
    };
    let info = OwnedValue::dict()
        .with("name", "payload")
        .with("piece length", BLOCK_SIZE as i64)
        .with("pieces", nt_hash::sha1(b"onetwo").0.to_vec())
        .with("files", vec![file("a"), file("b")]);
    let bytes = OwnedValue::dict().with("info", info).to_bytes();
    let meta = Arc::new(Metainfo::from_bytes(&bytes).unwrap());
    fs::create_dir(dir.join("payload")).unwrap();
    fs::write(dir.join("payload/a"), b"one").unwrap();
    fs::write(dir.join("payload/b"), b"two").unwrap();
    let (mut actor, _, io, _) = actor_with_metainfo(session, dir, meta);
    actor.check_deferred = true;
    (actor, io)
}

fn read_file(actor: &mut Actor, file: usize) -> oneshot::Receiver<Result<Bytes, StreamError>> {
    let (reply, data) = oneshot::channel();
    let (ack, mut queued) = oneshot::channel();
    actor.on_stream(
        StreamCmd::Read {
            file,
            offset: 0,
            len: 3,
            reply,
        },
        ack,
    );
    queued.try_recv().unwrap().unwrap();
    data
}

async fn skip_second_file(actor: &mut Actor, io: &mut mpsc::UnboundedReceiver<IoEvent>) {
    actor.queue_select(vec![Priority::Normal, Priority::Skip], None);
    let event = io.recv().await.unwrap();
    assert!(matches!(
        &event,
        IoEvent::SelectionApplied { result: Ok(()), .. }
    ));
    actor.on_io(event);
    assert_eq!(actor.file_prio[1], Priority::Skip);
    assert!(!actor.skip_mask.get(0));
}

fn assert_idle(actor: &Actor) {
    assert!(actor.readers.is_empty());
    assert_eq!(actor.range_reads, 0);
    assert_eq!(actor.shared.store.reserved_bytes(), 0);
}

#[tokio::test(start_paused = true)]
async fn skipped_file_cannot_read_its_verified_shared_piece() {
    let dir = tempfile::tempdir().unwrap();
    let session = Session::new(session_config()).await.unwrap();
    let (mut actor, mut io) = boundary(&session, dir.path());
    actor.mark_checked_piece(0);
    skip_second_file(&mut actor, &mut io).await;

    let mut skipped = read_file(&mut actor, 1);
    assert_eq!(skipped.try_recv().unwrap(), Err(StreamError::Skipped));
    assert_idle(&actor);

    let mut wanted = read_file(&mut actor, 0);
    let complete = io.recv().await.unwrap();
    assert_eq!(wanted.try_recv(), Err(oneshot::error::TryRecvError::Empty));
    assert_eq!(actor.range_reads, 1);
    assert_eq!(actor.shared.store.reserved_bytes(), 3);
    actor.on_io(complete);
    assert_eq!(wanted.try_recv().unwrap().unwrap(), &b"one"[..]);
    assert_idle(&actor);
}

#[tokio::test(start_paused = true)]
async fn skipping_a_file_rejects_a_read_waiting_for_its_shared_piece() {
    let dir = tempfile::tempdir().unwrap();
    let session = Session::new(session_config()).await.unwrap();
    let (mut actor, mut io) = boundary(&session, dir.path());
    let mut read = read_file(&mut actor, 1);
    assert_eq!(read.try_recv(), Err(oneshot::error::TryRecvError::Empty));
    assert_eq!(actor.readers.len(), 1);
    assert_eq!(actor.range_reads, 0);

    skip_second_file(&mut actor, &mut io).await;
    assert_eq!(read.try_recv().unwrap(), Err(StreamError::Skipped));
    assert_idle(&actor);
}

#[tokio::test(start_paused = true)]
async fn skipping_a_file_rejects_a_completed_read_before_delivery() {
    let dir = tempfile::tempdir().unwrap();
    let session = Session::new(session_config()).await.unwrap();
    let (mut actor, mut io) = boundary(&session, dir.path());
    actor.mark_checked_piece(0);
    let mut read = read_file(&mut actor, 1);
    let complete = io.recv().await.unwrap();
    assert!(
        matches!(&complete, IoEvent::RangeReadDone { result: Ok(bytes), .. } if bytes == &b"two"[..])
    );
    assert_eq!(read.try_recv(), Err(oneshot::error::TryRecvError::Empty));

    skip_second_file(&mut actor, &mut io).await;
    assert_eq!(actor.shared.store.reserved_bytes(), 3);
    actor.on_io(complete);
    assert_eq!(read.try_recv().unwrap(), Err(StreamError::Skipped));
    assert_idle(&actor);
}

#[tokio::test(start_paused = true)]
async fn cancelled_range_read_releases_its_reservation_at_completion() {
    let dir = tempfile::tempdir().unwrap();
    let session = Session::new(session_config()).await.unwrap();
    let (mut actor, mut io) = boundary(&session, dir.path());
    actor.mark_checked_piece(0);
    let read = read_file(&mut actor, 1);
    drop(read);
    let complete = io.recv().await.unwrap();
    assert_eq!(actor.range_reads, 1);
    assert_eq!(actor.shared.store.reserved_bytes(), 3);

    actor.on_io(complete);
    assert_idle(&actor);
}
