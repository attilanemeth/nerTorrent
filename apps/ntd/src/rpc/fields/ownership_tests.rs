use super::*;
use nt_api::TorrentId;

#[test]
fn owned_details_preserve_both_formats_duplicates_and_field_order() {
    let row = TorrentRow::new(
        TorrentId(7),
        "seed".into(),
        "/data".into(),
        TorrentState::Seeding,
    );
    let trackers = vec![json!({
        "id": 13, "tier": 0, "announce": "https://tracker.example/announce",
        "scrape": "https://tracker.example/scrape", "sitename": "tracker.example"
    })];
    let stats = vec![detail::tracker_stats(
        trackers[0].clone(),
        None,
        1_800_000_000,
    )];
    let peers = vec![json!({"address": "192.0.2.1", "rateToPeer": 17})];
    let peers_from = json!({"fromTracker": 1});
    let expected = json!({
        "id": 7, "trackers": trackers, "trackerStats": stats, "peers": peers,
        "peersFrom": peers_from, "pieces": "gA==",
        "magnetLink": "magnet:?xt=urn:btih:example",
        "trackerList": "https://tracker.example/announce",
        "file-count": 2, "fileCount": 2
    });
    for reverse in [false, true] {
        for format in ["objects", "table"] {
            let mut names: Vec<_> = expected.as_object().unwrap().keys().cloned().collect();
            if reverse {
                names.reverse();
            }
            let mut requested = names.clone();
            requested.extend(names.clone()); // Duplicate consuming fields must not empty the result.
            requested.push("unknown".into());
            let args = json!({"fields": requested, "format": format});
            let projection = Projection::parse(args.as_object().unwrap()).unwrap();
            let mut values = Values::new(None, Default::default(), Default::default());
            values.trackers = trackers.clone();
            values.tracker_stats = stats.clone();
            values.peers = peers.clone();
            values.peers_from = Some(peers_from.clone());
            values.pieces = "gA==".into();
            values.magnet_link = "magnet:?xt=urn:btih:example".into();
            values.tracker_list = "https://tracker.example/announce".into();
            values.file_count = 2;
            let rendered = projection.render(std::iter::once((&row, values)));
            if format == "objects" {
                assert_eq!(rendered, json!({"torrents": [expected]}));
            } else {
                let cells: Vec<_> = names.iter().map(|name| expected[name].clone()).collect();
                assert_eq!(rendered, json!({"torrents": [names, cells]}));
            }
        }
    }
}

#[test]
fn empty_owned_details_keep_their_protocol_types() {
    let row = TorrentRow::new(
        TorrentId(7),
        "magnet".into(),
        "/data".into(),
        TorrentState::Paused,
    );
    let args = json!({"fields": [
        "peers", "peersFrom", "trackerStats", "trackers", "pieces", "magnetLink", "trackerList"
    ]});
    let projection = Projection::parse(args.as_object().unwrap()).unwrap();
    let values = Values::new(None, Default::default(), Default::default());
    assert_eq!(
        projection.render(std::iter::once((&row, values))),
        json!({"torrents": [{
            "peers": [], "peersFrom": detail::peers_from(&[]), "trackerStats": [],
            "trackers": [], "pieces": "", "magnetLink": "", "trackerList": ""
        }]})
    );
}
