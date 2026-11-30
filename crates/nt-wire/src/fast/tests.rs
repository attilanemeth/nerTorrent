use std::net::{Ipv4Addr, Ipv6Addr};

use bytes::Bytes;
use proptest::prelude::*;

use super::*;

const FAST: Reserved = Reserved::NONE.with_fast_extension(true);

fn block(piece: u32) -> BlockRef {
    BlockRef {
        piece: PieceIndex(piece),
        offset: 0,
        len: 4,
    }
}

fn piece(block: BlockRef) -> Message {
    Message::Piece {
        piece: block.piece,
        offset: block.offset,
        data: Bytes::from_static(b"data"),
    }
}

fn extended_handshake() -> Message {
    Message::Extended {
        id: EXT_HANDSHAKE_ID,
        payload: Bytes::from_static(b"de"),
    }
}

#[test]
fn bep6_allowed_fast_vectors() {
    let ip = Ipv4Addr::new(80, 4, 4, 200).into();
    let hash = Id20([0xaa; 20]);
    let expected = [1059, 431, 808, 1217, 287, 376, 1188, 353, 508].map(PieceIndex);
    assert_eq!(allowed_fast_set(ip, hash, 1313, 7), expected[..7]);
    assert_eq!(allowed_fast_set(ip, hash, 1313, 9), expected);
}

#[test]
fn allowed_fast_empty_inputs_and_small_torrents() {
    let ip = Ipv4Addr::new(80, 4, 4, 200).into();
    let hash = Id20([0xaa; 20]);
    assert!(allowed_fast_set(Ipv6Addr::LOCALHOST.into(), hash, 1313, 9).is_empty());
    assert!(allowed_fast_set(ip, hash, 0, 10).is_empty());
    assert!(allowed_fast_set(ip, hash, 10, 0).is_empty());
    assert_eq!(allowed_fast_set(ip, hash, 1, 10), [PieceIndex(0)]);
    let mut all = allowed_fast_set(ip, hash, 3, 10);
    all.sort_unstable();
    assert_eq!(all, [0, 1, 2].map(PieceIndex));
}

#[test]
fn one_fast_bit_is_insufficient_in_both_directions() {
    for (local, remote) in [(Reserved::NONE, FAST), (FAST, Reserved::NONE)] {
        let mut peer = FastPeer::new(local, remote);
        for message in [
            Message::HaveAll,
            Message::HaveNone,
            Message::AllowedFast(PieceIndex(0)),
            Message::SuggestPiece(PieceIndex(0)),
            Message::RejectRequest(block(0)),
        ] {
            assert_eq!(peer.on_received(&message), Err(Violation::FastDisabled));
            assert_eq!(peer.on_sent(&message), Err(Violation::FastDisabled));
        }
        assert_eq!(
            peer.on_received(&Message::Request(block(0))),
            Ok(Action::None)
        );
        assert_eq!(peer.on_sent(&Message::Choke), Ok(Action::None));
    }
}

#[test]
fn availability_has_one_opening_slot_per_direction() {
    for first in [
        Message::HaveAll,
        Message::HaveNone,
        Message::Bitfield(Bytes::new()),
    ] {
        let mut peer = FastPeer::new(FAST, FAST);
        assert_eq!(peer.on_sent(&extended_handshake()), Ok(Action::None));
        assert_eq!(peer.on_sent(&first), Ok(Action::None));
        assert_eq!(peer.on_received(&first), Ok(Action::None));
        for late in [
            Message::HaveAll,
            Message::HaveNone,
            Message::Bitfield(Bytes::new()),
        ] {
            assert_eq!(peer.on_sent(&late), Err(Violation::AvailabilityOrder));
            assert_eq!(peer.on_received(&late), Err(Violation::AvailabilityOrder));
        }
    }
    let mut peer = FastPeer::new(FAST, FAST);
    assert_eq!(peer.on_received(&extended_handshake()), Ok(Action::None));
    assert_eq!(peer.on_received(&Message::HaveNone), Ok(Action::None));

    for first in [Message::Interested, Message::KeepAlive] {
        let mut peer = FastPeer::new(FAST, FAST);
        assert_eq!(peer.on_received(&first), Ok(Action::None));
        assert_eq!(peer.on_received(&extended_handshake()), Ok(Action::None));
        assert_eq!(
            peer.on_received(&Message::HaveAll),
            Err(Violation::AvailabilityOrder)
        );
    }
}

#[test]
fn local_choke_rejects_pending_uploads_except_allowed_fast() {
    let mut peer = FastPeer::new(FAST, FAST);
    let normal = block(7);
    let allowed = block(4);
    assert_eq!(
        peer.on_sent(&Message::AllowedFast(allowed.piece)),
        Ok(Action::None)
    );
    assert_eq!(
        peer.on_received(&Message::Request(normal)),
        Ok(Action::Reject(normal))
    );
    assert_eq!(
        peer.on_received(&Message::Request(allowed)),
        Ok(Action::Upload(allowed))
    );
    assert_eq!(peer.on_sent(&Message::Unchoke), Ok(Action::None));
    assert_eq!(
        peer.on_received(&Message::Request(normal)),
        Ok(Action::Upload(normal))
    );
    assert_eq!(
        peer.on_sent(&Message::Choke),
        Ok(Action::ChokeUploads(vec![normal]))
    );
    assert_eq!(peer.on_sent(&Message::Choke), Ok(Action::None));
    assert_eq!(
        peer.on_sent(&piece(normal)),
        Err(Violation::UnexpectedReply(normal))
    );
    assert_eq!(peer.on_sent(&piece(allowed)), Ok(Action::None));
    // Even allowed requests can be declined if the caller cannot serve them.
    assert_eq!(
        peer.on_received(&Message::Request(allowed)),
        Ok(Action::Upload(allowed))
    );
    assert_eq!(
        peer.on_sent(&Message::RejectRequest(allowed)),
        Ok(Action::None)
    );
    assert_eq!(
        peer.on_sent(&Message::RejectRequest(allowed)),
        Err(Violation::UnexpectedReply(allowed))
    );
}

#[test]
fn remote_choke_preserves_downloads_and_only_allowed_fast_permits_new_requests() {
    let mut peer = FastPeer::new(FAST, FAST);
    let normal = block(7);
    let allowed = block(4);
    assert_eq!(peer.on_received(&Message::Unchoke), Ok(Action::None));
    assert_eq!(peer.on_sent(&Message::Request(normal)), Ok(Action::None));
    assert_eq!(peer.on_received(&Message::Choke), Ok(Action::None));
    assert_eq!(
        peer.on_received(&Message::SuggestPiece(normal.piece)),
        Ok(Action::Suggest(normal.piece))
    );
    assert!(!peer.can_request(normal.piece));
    assert_eq!(
        peer.on_sent(&Message::Request(normal)),
        Err(Violation::RequestWhileChoked)
    );
    assert_eq!(
        peer.on_received(&Message::AllowedFast(allowed.piece)),
        Ok(Action::None)
    );
    assert!(peer.can_request(allowed.piece));
    assert_eq!(peer.on_sent(&Message::Request(allowed)), Ok(Action::None));
    assert_eq!(
        peer.on_received(&Message::RejectRequest(normal)),
        Ok(Action::None)
    );
    assert_eq!(peer.on_received(&piece(allowed)), Ok(Action::None));
    assert_eq!(
        peer.on_received(&piece(allowed)),
        Err(Violation::UnexpectedReply(allowed))
    );
    assert_eq!(
        peer.on_received(&Message::RejectRequest(normal)),
        Err(Violation::UnexpectedReply(normal))
    );
}

#[test]
fn cancellation_settles_upload_and_keeps_download_pending_until_reply() {
    let mut peer = FastPeer::new(FAST, FAST);
    let block = block(0);
    let request = Message::Request(block);
    let cancel = Message::Cancel(block);
    assert_eq!(peer.on_sent(&Message::Unchoke), Ok(Action::None));
    assert_eq!(peer.on_received(&Message::Unchoke), Ok(Action::None));
    assert_eq!(peer.on_received(&request), Ok(Action::Upload(block)));
    assert_eq!(peer.on_received(&request), Ok(Action::Reject(block)));
    assert_eq!(peer.on_received(&cancel), Ok(Action::CancelUpload(block)));
    assert_eq!(peer.on_received(&cancel), Ok(Action::None));
    assert_eq!(peer.on_sent(&request), Ok(Action::None));
    assert_eq!(peer.on_sent(&cancel), Ok(Action::None));
    assert_eq!(peer.on_sent(&request), Err(Violation::DuplicateDownload));
    assert_eq!(peer.on_received(&piece(block)), Ok(Action::None));
    assert_eq!(peer.on_sent(&request), Ok(Action::None));
}

#[test]
fn configured_limits_bound_requests_and_advertisements() {
    let mut peer = FastPeer::with_limits(
        FAST,
        FAST,
        Limits {
            uploads: 1,
            downloads: 1,
            allowed_pieces: 1,
        },
    );
    let a = block(0);
    let b = block(1);
    assert_eq!(
        peer.on_sent(&Message::AllowedFast(a.piece)),
        Ok(Action::None)
    );
    assert_eq!(
        peer.on_sent(&Message::AllowedFast(a.piece)),
        Ok(Action::None)
    );
    assert_eq!(
        peer.on_sent(&Message::AllowedFast(b.piece)),
        Err(Violation::AllowedFastLimit)
    );
    assert_eq!(
        peer.on_received(&Message::AllowedFast(a.piece)),
        Ok(Action::None)
    );
    assert_eq!(
        peer.on_received(&Message::AllowedFast(b.piece)),
        Ok(Action::None)
    );
    assert!(!peer.can_request(b.piece));
    assert_eq!(peer.on_received(&Message::Unchoke), Ok(Action::None));
    assert_eq!(peer.on_sent(&Message::Unchoke), Ok(Action::None));
    assert_eq!(
        peer.on_received(&Message::Request(a)),
        Ok(Action::Upload(a))
    );
    assert_eq!(
        peer.on_received(&Message::Request(b)),
        Ok(Action::Reject(b))
    );
    assert_eq!(peer.on_sent(&Message::Request(a)), Ok(Action::None));
    assert_eq!(
        peer.on_sent(&Message::Request(b)),
        Err(Violation::DownloadLimit)
    );
}

proptest! {
    #[test]
    fn fast_transitions_do_not_panic(
        fast in any::<bool>(),
        events in prop::collection::vec((any::<bool>(), 0u8..14, 0u32..8), 0..200),
    ) {
        let mut peer = FastPeer::new(FAST, Reserved::NONE.with_fast_extension(fast));
        for (sent, kind, index) in events {
            let block = block(index);
            let message = match kind {
                0 => Message::Choke,
                1 => Message::Unchoke,
                2 => Message::HaveAll,
                3 => Message::HaveNone,
                4 => Message::Bitfield(Bytes::new()),
                5 => extended_handshake(),
                6 => Message::AllowedFast(block.piece),
                7 => Message::SuggestPiece(block.piece),
                8 => Message::Request(block),
                9 => Message::Cancel(block),
                10 => Message::RejectRequest(block),
                11 => piece(block),
                12 => Message::Have(block.piece),
                _ => Message::KeepAlive,
            };
            let _ = if sent { peer.on_sent(&message) } else { peer.on_received(&message) };
        }
    }

    #[test]
    fn allowed_fast_prefix_and_subnet_stability(
        prefix in any::<[u8; 3]>(),
        hash in any::<[u8; 20]>(),
        pieces in 0u32..128,
        k in 0u32..16,
    ) {
        let [a, b, c] = prefix;
        let shorter = allowed_fast_set(Ipv4Addr::new(a, b, c, 0).into(), Id20(hash), pieces, k);
        let longer = allowed_fast_set(Ipv4Addr::new(a, b, c, 255).into(), Id20(hash), pieces, k + 1);
        prop_assert!(longer.starts_with(&shorter));
        prop_assert_eq!(longer.len(), (k + 1).min(pieces) as usize);
        prop_assert_eq!(longer.iter().collect::<HashSet<_>>().len(), longer.len());
        prop_assert!(longer.iter().all(|p| p.0 < pieces));
    }
}
