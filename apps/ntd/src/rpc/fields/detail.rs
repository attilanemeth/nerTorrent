//! Translation of engine detail samples to Transmission 4's wire types.

use base64::Engine as _;
use nt_api::snapshot::{
    PeerSnapshot, PeerSource, PeerTransport, PieceMap, TrackerSnapshot, TrackerStatus,
};
use serde_json::{Value, json};

pub(in crate::rpc) fn peer(peer: &PeerSnapshot) -> Value {
    let flags = peer.flags;
    // Unknown progress means that the session is still fetching metadata.
    let downloading = peer.progress.is_none() || (flags.am_interested && !flags.peer_choking);
    let uploading = flags.peer_interested && !flags.am_choking;
    let mut flag_string = String::new();
    // Transmission 4.0.6's peer-mgr.cc order.
    for (enabled, flag) in [
        (peer.transport == PeerTransport::Utp, 'T'),
        (flags.optimistic, 'O'),
        (
            downloading || flags.am_interested,
            if downloading { 'D' } else { 'd' },
        ),
        (flags.peer_interested, if uploading { 'U' } else { 'u' }),
        (!flags.peer_choking && !flags.am_interested, 'K'),
        (!flags.am_choking && !flags.peer_interested, '?'),
        (peer.encrypted, 'E'),
        (peer.source == PeerSource::Dht, 'H'),
        (peer.source == PeerSource::Pex, 'X'),
        (flags.incoming, 'I'),
    ] {
        if enabled {
            flag_string.push(flag);
        }
    }
    json!({
        "address": peer.addr.ip().to_string(),
        "port": peer.addr.port(),
        "clientName": peer.client.as_deref().unwrap_or_default(),
        "clientIsChoked": flags.peer_choking,
        "clientIsInterested": flags.am_interested,
        "peerIsChoked": flags.am_choking,
        "peerIsInterested": flags.peer_interested,
        "flagStr": flag_string,
        "isDownloadingFrom": downloading,
        "isUploadingTo": uploading,
        "isEncrypted": peer.encrypted,
        "isIncoming": flags.incoming,
        "isUTP": peer.transport == PeerTransport::Utp,
        "progress": peer.progress.map_or(0.0, |p| f64::from(p.as_ppm()) / 1_000_000.0),
        "rateToClient": peer.down_rate,
        "rateToPeer": peer.up_rate,
    })
}

pub(in crate::rpc) fn peers_from(peers: &[PeerSnapshot]) -> Value {
    // The engine exposes connected peers, not Transmission's retained peer pool.
    let count = |source| peers.iter().filter(|p| p.source == source).count();
    json!({
        "fromCache": 0,
        "fromDht": count(PeerSource::Dht),
        "fromIncoming": count(PeerSource::Incoming),
        "fromLpd": count(PeerSource::Lsd),
        "fromLtep": 0,
        "fromPex": count(PeerSource::Pex),
        "fromTracker": count(PeerSource::Tracker),
    })
}

pub(in crate::rpc) fn tracker_stats(
    mut tracker: Value,
    sample: Option<&TrackerSnapshot>,
    now: i64,
) -> Value {
    let status = sample.map(|s| s.status);
    let last = sample.and_then(|s| s.last_announce_secs);
    let next = sample.and_then(|s| s.next_announce_secs);
    let seconds = |value: u64| i64::try_from(value).unwrap_or(i64::MAX);
    let last_time = last.map_or(0, |ago| now.saturating_sub(seconds(ago)).max(0));
    let next_time = next.map_or(0, |after| now.saturating_add(seconds(after)));
    let state = match status {
        Some(TrackerStatus::Updating) => 3,
        Some(TrackerStatus::Disabled) | None => 0,
        _ if next == Some(0) => 2,
        _ if next.is_some() => 1,
        _ => 0,
    };
    let count = |value: Option<u32>| value.map_or(-1, i64::from);
    let error = sample
        .and_then(|s| s.last_error.as_deref())
        .unwrap_or_default();
    let host = tracker["announce"]
        .as_str()
        .and_then(|announce| reqwest::Url::parse(announce).ok())
        .and_then(|url| {
            let host = url.host()?;
            Some(match url.port_or_known_default() {
                Some(port) => format!("{host}:{port}"),
                None => host.to_string(),
            })
        })
        .unwrap_or_default();
    // The sample has attempt-start times, not reply times. Completed attempts
    // use that approximation; an in-flight attempt must not look completed.
    let reply_time = if matches!(status, Some(TrackerStatus::Working | TrackerStatus::Error)) {
        last_time
    } else {
        0
    };
    let extra = json!({
        "host": host,
        "announceState": state,
        "hasAnnounced": last.is_some(),
        "lastAnnounceStartTime": last_time,
        "lastAnnounceTime": reply_time,
        "lastAnnounceSucceeded": status == Some(TrackerStatus::Working),
        "lastAnnounceResult": error,
        "lastAnnounceTimedOut": false,
        "lastAnnouncePeerCount": -1,
        "nextAnnounceTime": next_time,
        "seederCount": count(sample.and_then(|s| s.seeders)),
        "leecherCount": count(sample.and_then(|s| s.leechers)),
        "downloadCount": count(sample.and_then(|s| s.downloaded)),
        // Detailed scrape history and backup selection are not exposed by the engine.
        "isBackup": false,
        "hasScraped": sample.is_some_and(|s| s.downloaded.is_some()),
        "scrapeState": 0,
        "lastScrapeStartTime": 0,
        "lastScrapeTime": 0,
        // A retained successful sample does not describe the latest scrape attempt.
        "lastScrapeSucceeded": false,
        "lastScrapeResult": "",
        "lastScrapeTimedOut": false,
        "nextScrapeTime": 0,
    });
    if let (Some(row), Value::Object(extra)) = (tracker.as_object_mut(), extra) {
        row.extend(extra);
    }
    tracker
}

pub(in crate::rpc) fn pieces(map: &PieceMap) -> String {
    // Engine: two low-bit-first bits per piece. Transmission: one MSB-first bit.
    let mut bits = vec![0u8; (map.piece_count as usize).div_ceil(8)];
    for i in 0..map.piece_count as usize {
        if map
            .packed
            .get(i / 4)
            .is_some_and(|byte| (byte >> (2 * (i % 4))) & 3 == 1)
        {
            bits[i / 8] |= 0x80 >> (i % 8);
        }
    }
    base64::engine::general_purpose::STANDARD.encode(bits)
}

#[cfg(test)]
mod tests {
    use nt_api::snapshot::{PeerFlags, Progress};

    use super::*;

    #[test]
    fn piece_bits_use_network_order_and_clear_padding() {
        let map = PieceMap {
            piece_count: 9,
            // Verified: 0, 3, 5, 8. Downloading and skipped must remain unset.
            packed: vec![0b01_11_10_01, 0b00_00_01_00, 0b01],
        };
        assert_eq!(pieces(&map), "lIA=");
        assert_eq!(
            pieces(&PieceMap {
                piece_count: 0,
                packed: vec![]
            }),
            ""
        );
    }

    #[test]
    fn peer_direction_flags_and_rates_follow_the_local_client() {
        let sample = PeerSnapshot {
            addr: "[2001:db8::1]:51413".parse().expect("address"),
            client: Some("example peer".into()),
            flags: PeerFlags {
                incoming: true,
                peer_choking: true,
                am_interested: true,
                peer_interested: true,
                am_choking: false,
                ..Default::default()
            },
            up_rate: 2000,
            down_rate: 1000,
            progress: Some(Progress::try_from(250_000).expect("progress")),
            transport: PeerTransport::Utp,
            encrypted: true,
            source: PeerSource::Incoming,
        };
        let row = peer(&sample);
        assert_eq!(row["address"], "2001:db8::1");
        assert_eq!(row["port"], 51413);
        assert_eq!(row["rateToClient"], 1000);
        assert_eq!(row["rateToPeer"], 2000);
        assert_eq!(row["progress"], 0.25);
        assert_eq!(row["clientIsChoked"], true);
        assert_eq!(row["peerIsChoked"], false);
        assert_eq!(row["isDownloadingFrom"], false);
        assert_eq!(row["isUploadingTo"], true);
        assert_eq!(row["flagStr"], "TdUEI");
        assert_eq!(peers_from(&[sample])["fromIncoming"], 1);
    }

    #[test]
    fn idle_and_metadata_peer_flags_do_not_follow_sampled_rates() {
        let mut sample = PeerSnapshot {
            addr: "127.0.0.1:51413".parse().expect("address"),
            client: None,
            flags: PeerFlags::default(),
            up_rate: 2000,
            down_rate: 1000,
            progress: Some(Progress::ZERO),
            transport: PeerTransport::Tcp,
            encrypted: false,
            source: PeerSource::Manual,
        };
        let row = peer(&sample);
        assert_eq!(row["flagStr"], "K?");
        assert_eq!(row["isDownloadingFrom"], false);
        assert_eq!(row["isUploadingTo"], false);
        sample.progress = None;
        let row = peer(&sample);
        assert_eq!(row["flagStr"], "DK?");
        assert_eq!(row["isDownloadingFrom"], true);
    }

    #[test]
    fn tracker_states_use_unix_seconds_and_unknown_count_sentinels() {
        let tracker = json!({
            "id": 7, "tier": 2, "announce": "https://tracker.example/announce",
            "scrape": "https://tracker.example/scrape", "sitename": "tracker.example"
        });
        let mut sample = TrackerSnapshot {
            url: "https://tracker.example/announce".into(),
            tier: 2,
            status: TrackerStatus::Working,
            last_error: None,
            seeders: Some(0),
            leechers: Some(12),
            downloaded: None,
            next_announce_secs: Some(30),
            last_announce_secs: Some(5),
        };
        let row = tracker_stats(tracker.clone(), Some(&sample), 1000);
        assert_eq!(row["id"], 7);
        assert_eq!(row["announceState"], 1);
        assert_eq!(row["lastAnnounceTime"], 995);
        assert_eq!(row["nextAnnounceTime"], 1030);
        assert_eq!(row["lastAnnounceSucceeded"], true);
        assert_eq!(row["seederCount"], 0);
        assert_eq!(row["leecherCount"], 12);
        assert_eq!(row["downloadCount"], -1);
        assert_eq!(row["lastAnnouncePeerCount"], -1);
        assert_eq!(row["host"], "tracker.example:443");
        assert_eq!(row["hasScraped"], false);
        sample.status = TrackerStatus::Updating;
        sample.downloaded = Some(7);
        let updating = tracker_stats(tracker.clone(), Some(&sample), 1000);
        assert_eq!(updating["announceState"], 3);
        assert_eq!(updating["lastAnnounceTime"], 0);
        assert_eq!(updating["lastAnnounceStartTime"], 995);
        assert_eq!(updating["hasScraped"], true);
        sample.status = TrackerStatus::Error;
        sample.last_error = Some("unavailable".into());
        sample.next_announce_secs = Some(0);
        let row = tracker_stats(tracker.clone(), Some(&sample), 1000);
        assert_eq!(row["announceState"], 2);
        assert_eq!(row["lastAnnounceResult"], "unavailable");
        assert_eq!(row["lastAnnounceSucceeded"], false);
        let empty = tracker_stats(tracker, None, 1000);
        assert_eq!(empty["lastAnnounceTime"], 0);
        assert_eq!(empty["hasAnnounced"], false);
        assert_eq!(empty["seederCount"], -1);
        let ipv6 = tracker_stats(
            json!({"announce": "udp://[2001:db8::1]:6969/announce"}),
            None,
            1000,
        );
        assert_eq!(ipv6["host"], "[2001:db8::1]:6969");
    }
}
