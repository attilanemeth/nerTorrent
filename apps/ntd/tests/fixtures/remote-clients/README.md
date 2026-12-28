# Transmission remote-client fixtures

`torrent-fields.json` records required JSON types for the union of:

- Transmission 4.0.6 `transmission-remote` list, details, files, peers, and trackers views
  ([request fields](https://github.com/transmission/transmission/blob/4.0.6/utils/remote.cc)).
- Tremotesf Android's list, details, limits, peers, trackers, and web-seed views
  ([request schemas](https://github.com/equeim/tremotesf-android/tree/6f8590ccb38c4948ef76a8cfcc806a94b07c66bd/rpc/src/main/kotlin/org/equeim/tremotesf/rpc/requests)).
- Transmission's piece bitfield and peer-source detail fields
  ([RPC 17 specification](https://github.com/transmission/transmission/blob/4.0.6/docs/rpc-spec.md)).

The HTTP tests request these fields in both object and table formats, including paused
v1, v2, and hybrid torrents and magnets awaiting metadata. Missing or null fields fail
the type checks. Nested tracker data and real metainfo values have separate assertions.
A loopback transfer checks nonempty peer rows, verified piece bits, and payload activity
through the HTTP service. Checker tests distinguish examined pieces from valid data.

To run the optional smoke test against an installed `transmission-remote` executable:

```sh
TRANSMISSION_REMOTE=/path/to/transmission-remote \
  cargo test -p ntd --test sonarr transmission_remote_smoke -- --ignored --nocapture
```

The test starts an isolated loopback daemon with discovery disabled and uses synthetic
test data. It does not connect to a user's running daemon.
