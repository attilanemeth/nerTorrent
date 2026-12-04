//! What a restored magnet may tell the DHT and the LAN when its saved metadata is lost,
//! corrupt or unreadable (BEP 27: a private info hash must never leave through them).

use super::tracker_registration::{magnet_actor_for, next_io};
use super::*;
use crate::{dht, lsd};
use tokio::sync::mpsc::error::TryRecvError;

fn private_info() -> Bytes {
    Bytes::from(
        nt_bencode::OwnedValue::dict()
            .with("name", "private.bin")
            .with("length", 1)
            .with("piece length", 16384)
            .with("pieces", nt_hash::sha1(b"x").0.to_vec())
            .with("private", 1)
            .to_bytes(),
    )
}

type Commands = (mpsc::Receiver<dht::Cmd>, mpsc::UnboundedReceiver<lsd::Cmd>);

/// A session on `state` with DHT and LSD test channels, and an actor for `id`.
async fn restored(
    state: &Path,
    id: Id20,
) -> (Actor, mpsc::UnboundedReceiver<IoEvent>, Commands, Session) {
    let magnet = Magnet::parse(&format!("magnet:?xt=urn:btih:{id}")).expect("magnet");
    restored_magnet(state, magnet).await
}

async fn restored_magnet(
    state: &Path,
    magnet: Magnet,
) -> (Actor, mpsc::UnboundedReceiver<IoEvent>, Commands, Session) {
    let session = Session::new(SessionConfig {
        state_dir: Some(state.to_path_buf()),
        ..session_config()
    })
    .await
    .expect("session");
    let (dht, dht_commands) = dht::DhtHandle::test_channel();
    let (lsd, lsd_commands) = lsd::LsdHandle::test_channel();
    session.shared.network.send_modify(|current| {
        let network =
            Arc::get_mut(current.as_mut().expect("offline network")).expect("no socket tasks");
        network.dhts[0] = Some(dht);
        network.lsd = Some(lsd);
    });
    let (mut actor, io) = magnet_actor_for(&session, state, magnet);
    actor.paused = false;
    actor.queued = false;
    (actor, io, (dht_commands, lsd_commands), session)
}

/// Runs the saved-metadata check to its end: every event up to `SavedMetadata` is handled.
async fn finish_cache_check(actor: &mut Actor, io: &mut mpsc::UnboundedReceiver<IoEvent>) {
    actor.start_saved_metadata();
    while actor.saved_metadata_pending {
        actor.on_io(next_io(io).await);
    }
}

fn assert_closed((dht, lsd): &mut Commands) {
    assert!(matches!(dht.try_recv(), Err(TryRecvError::Empty)), "DHT");
    assert!(matches!(lsd.try_recv(), Err(TryRecvError::Empty)), "LSD");
}

#[tokio::test]
async fn private_marker_from_confirmed_metadata_outlives_the_info_cache() {
    let state = tempfile::tempdir().expect("state");
    let info = private_info();
    let id = nt_hash::sha1(&info);
    let dir = resume::dir(state.path());
    resume::save_info(&dir, id, &info).expect("cache");

    // First run: the cached private metadata is authenticated; that writes the marker.
    {
        let (mut actor, mut io, mut commands, _session) = restored(state.path(), id).await;
        finish_cache_check(&mut actor, &mut io).await;
        assert!(actor.private);
        for write in std::mem::take(&mut actor.state_writes) {
            write.await.expect("state write");
        }
        assert_closed(&mut commands);
    }
    std::fs::remove_file(dir.join(format!("{id}.info"))).expect("lose the cache");
    assert!(dir.join(format!("{id}.private")).exists());

    // Restart: no cache at all, only the marker.
    let (mut actor, mut io, mut commands, _session) = restored(state.path(), id).await;
    finish_cache_check(&mut actor, &mut io).await;
    assert!(actor.private);
    assert_closed(&mut commands);
}

#[tokio::test]
async fn corrupt_cache_with_the_right_size_keeps_discovery_closed() {
    let state = tempfile::tempdir().expect("state");
    let info = private_info();
    let id = nt_hash::sha1(&info);
    let mut wrong = info.to_vec();
    *wrong.last_mut().expect("bytes") ^= 1;
    resume::save_info(&resume::dir(state.path()), id, &wrong).expect("cache");

    let (mut actor, mut io, mut commands, _session) = restored(state.path(), id).await;
    finish_cache_check(&mut actor, &mut io).await;
    assert!(actor.privacy_unknown && actor.fetch.is_some());
    assert_closed(&mut commands);
}

#[tokio::test]
async fn unreadable_cache_keeps_discovery_closed() {
    let state = tempfile::tempdir().expect("state");
    let id = nt_hash::sha1(b"unreadable cache");
    // A directory where the cache file should be: it opens, but cannot be read.
    std::fs::create_dir_all(resume::dir(state.path()).join(format!("{id}.info"))).expect("dir");

    let (mut actor, mut io, mut commands, _session) = restored(state.path(), id).await;
    finish_cache_check(&mut actor, &mut io).await;
    assert!(actor.privacy_unknown);
    assert_closed(&mut commands);
}

#[tokio::test]
async fn lost_cache_of_a_torrent_with_a_resume_record_keeps_discovery_closed() {
    let state = tempfile::tempdir().expect("state");
    let id = nt_hash::sha1(b"lost cache");
    let dir = resume::dir(state.path());
    std::fs::create_dir_all(&dir).expect("resume dir");
    // Whatever the record holds, its presence shows the torrent had metadata.
    std::fs::write(dir.join(format!("v1-{id}.resume")), b"x").expect("record");

    let (mut actor, mut io, mut commands, _session) = restored(state.path(), id).await;
    finish_cache_check(&mut actor, &mut io).await;
    assert!(actor.privacy_unknown);
    assert_closed(&mut commands);
}

#[tokio::test]
async fn fresh_magnet_without_any_saved_state_still_uses_discovery() {
    let state = tempfile::tempdir().expect("state");
    let id = nt_hash::sha1(b"fresh");
    let (mut actor, mut io, (mut dht, mut lsd), _session) = restored(state.path(), id).await;
    finish_cache_check(&mut actor, &mut io).await;
    assert!(!actor.privacy_unknown && !actor.private);
    assert!(matches!(dht.try_recv(), Ok(dht::Cmd::Track(..))));
    assert!(matches!(lsd.try_recv(), Ok(lsd::Cmd::Track(..))));
}

/// The checkpoint of a hybrid torrent is written under both hashes; a magnet names one.
async fn hybrid_checkpoint_found_by_one_hash(by_v2: bool) {
    let state = tempfile::tempdir().expect("state");
    let v1 = nt_hash::sha1(b"hybrid v1");
    let v2 = nt_hash::sha256(b"hybrid v2");
    let dir = resume::dir(state.path());
    std::fs::create_dir_all(&dir).expect("resume dir");
    std::fs::write(dir.join(format!("hybrid-{v1}-{v2}.resume")), b"x").expect("record");
    let magnet = if by_v2 {
        format!("magnet:?xt=urn:btmh:1220{v2}")
    } else {
        format!("magnet:?xt=urn:btih:{v1}")
    };
    let magnet = Magnet::parse(&magnet).expect("magnet");
    let swarm = magnet.info_hash;
    let (mut actor, mut io, mut commands, _session) = restored_magnet(state.path(), magnet).await;
    assert_eq!(actor.swarm_hash, swarm);
    assert!(matches!(swarm, InfoHash::V1(_) | InfoHash::V2(_)));
    finish_cache_check(&mut actor, &mut io).await;
    assert!(actor.privacy_unknown);
    assert_closed(&mut commands);
}

#[tokio::test]
async fn hybrid_checkpoint_is_found_by_a_v1_magnet() {
    hybrid_checkpoint_found_by_one_hash(false).await;
}

#[tokio::test]
async fn hybrid_checkpoint_is_found_by_a_v2_magnet() {
    hybrid_checkpoint_found_by_one_hash(true).await;
}
