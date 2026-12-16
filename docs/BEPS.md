# Supported BEPs

Which [BitTorrent Enhancement Proposals](https://www.bittorrent.org/beps/bep_0000.html) nerTorrent
implements, checked against the code as of v0.1.0. The proxy notes were updated on 2026-12-14.

Status:

- **Yes**: implemented and used by the engine (desktop app, `nt` and `ntd`).
- **Partial**: some of the BEP is implemented or used; the note says what is missing.
- **No**: not implemented.

## Supported

| BEP | Name | Status | Notes | Where |
|----:|------|--------|-------|-------|
| [3](https://www.bittorrent.org/beps/bep_0003.html) | The BitTorrent Protocol | Yes | Metainfo, HTTP tracker announce, peer wire protocol. | `nt-metainfo`, `nt-tracker` (`http`), `nt-wire` |
| [5](https://www.bittorrent.org/beps/bep_0005.html) | DHT Protocol | Yes | Routing table saved to `dht.dat` across restarts; `implied_port`. | `nt-dht`, `nt-session` (`dht`) |
| [6](https://www.bittorrent.org/beps/bep_0006.html) | Fast Extension | Yes | Have All/None, Reject, Allowed Fast, Suggest Piece. | `nt-wire` (`fast`), `nt-session` (`peer`) |
| [7](https://www.bittorrent.org/beps/bep_0007.html) | IPv6 Tracker Extension | Yes | Compact IPv6 peers, `ipv4`/`ipv6` parameters, announces per address family. | `nt-tracker` (`http`, `client/dual`) |
| [9](https://www.bittorrent.org/beps/bep_0009.html) | Extension for Peers to Send Metadata Files | Yes | `ut_metadata`, magnet links. | `nt-wire` (`ut_metadata`), `nt-metainfo` (`magnet`) |
| [10](https://www.bittorrent.org/beps/bep_0010.html) | Extension Protocol | Yes | Extended handshake, `yourip`. | `nt-wire` (`extended`) |
| [11](https://www.bittorrent.org/beps/bep_0011.html) | Peer Exchange (PEX) | Yes | `ut_pex`, IPv4 and IPv6, flags. Off for private torrents. | `nt-wire` (`pex`), `nt-session` (`torrent/pex`) |
| [12](https://www.bittorrent.org/beps/bep_0012.html) | Multitracker Metadata Extension | Yes | `announce-list` tiers, shared announce scheduler. | `nt-tracker` (`scheduler`), `nt-session` (`trackers`) |
| [14](https://www.bittorrent.org/beps/bep_0014.html) | Local Service Discovery | Yes | IPv4 and IPv6 multicast. Off for private torrents. | `nt-net` (`lsd`), `nt-session` (`lsd`) |
| [15](https://www.bittorrent.org/beps/bep_0015.html) | UDP Tracker Protocol | Yes | Connect, announce (IPv4/IPv6), scrape. | `nt-tracker` (`udp`, `udp_client`) |
| [19](https://www.bittorrent.org/beps/bep_0019.html) | WebSeed (GetRight style) | Yes | `url-list` and magnet `ws=`. | `nt-webseed`, `nt-session` (`webseed`) |
| [20](https://www.bittorrent.org/beps/bep_0020.html) | Peer ID Conventions | Yes | Azureus style, prefix `-NT0001-`. | `nt-session` (`util`) |
| [21](https://www.bittorrent.org/beps/bep_0021.html) | Extension for Partial Seeds | Yes | `upload_only` in the handshake and as a message; partial seeds count as seeds when seeding. | `nt-wire` (`extended`), `nt-session` |
| [23](https://www.bittorrent.org/beps/bep_0023.html) | Tracker Returns Compact Peer Lists | Yes | | `nt-tracker` (`http`) |
| [27](https://www.bittorrent.org/beps/bep_0027.html) | Private Torrents | Yes | Private torrents use trackers only: no DHT, PEX or LSD. | `nt-metainfo`, `nt-session` |
| [29](https://www.bittorrent.org/beps/bep_0029.html) | uTorrent Transport Protocol (uTP) | Yes | LEDBAT congestion control, path MTU discovery. | `nt-utp` |
| [32](https://www.bittorrent.org/beps/bep_0032.html) | IPv6 Extension for DHT | Yes | Separate IPv4 and IPv6 DHTs, `nodes6`, `want`. | `nt-dht` (`driver/dual_stack`) |
| [41](https://www.bittorrent.org/beps/bep_0041.html) | UDP Tracker Protocol Extensions | Yes | URLData (path and query of the tracker URL). | `nt-tracker` (`udp`) |
| [42](https://www.bittorrent.org/beps/bep_0042.html) | DHT Security Extension | Yes | Node IDs derived from the external IP, which is learned by voting. | `nt-dht` (`id`, `routing`) |
| [43](https://www.bittorrent.org/beps/bep_0043.html) | Read-only DHT Nodes | Yes | Read-only nodes are not added to the routing table. Running as a read-only node is supported by `nt-dht` but not used. | `nt-dht` (`node`) |
| [47](https://www.bittorrent.org/beps/bep_0047.html) | Padding Files and Extended File Attributes | Partial | Pad files and symlinks are supported. The `x` (executable) and `h` (hidden) attributes are parsed but not applied to files on disk. | `nt-metainfo`, `nt-storage` |
| [48](https://www.bittorrent.org/beps/bep_0048.html) | Tracker Protocol Extension: Scrape | Yes | Scrape URL derived from the announce URL; periodic scrape. | `nt-tracker` (`http`) |
| [52](https://www.bittorrent.org/beps/bep_0052.html) | The BitTorrent Protocol Specification v2 | Yes | v1, v2 and hybrid torrents, `btmh` magnets, hash request/response messages, joining both swarms of a hybrid, torrent creation. Limits: hybrid magnets use v1 hashes and do not fetch missing v2 piece layers; `.torrent` files without required piece layers are rejected. | `nt-metainfo`, `nt-wire` (`v2hash`), `nt-session` |
| [53](https://www.bittorrent.org/beps/bep_0053.html) | Magnet URI extension: Select specific file indices | Yes | `so=` is applied when the metadata arrives. | `nt-metainfo` (`magnet`), `nt-session` (`torrent/selection`) |
| [54](https://www.bittorrent.org/beps/bep_0054.html) | The `lt_donthave` extension | Yes | Sent and received. | `nt-wire` (`extended`), `nt-session` (`peer`) |
| [55](https://www.bittorrent.org/beps/bep_0055.html) | Holepunch extension | Yes | `ut_holepunch` as relay, initiator and target; the connection uses uTP. | `nt-wire` (`holepunch`), `nt-session` (`torrent/holepunch`) |

## Partly supported

These are implemented in a protocol crate, but the engine does not use (or expose) all of it yet.

| BEP | Name | Status | Notes | Where |
|----:|------|--------|-------|-------|
| [17](https://www.bittorrent.org/beps/bep_0017.html) | HTTP Seeding (Hoffman style) | Partial | `httpseeds` is parsed and kept, and the HTTP fetcher can download pieces, but the session schedules only BEP 19 web seeds. | `nt-metainfo`, `nt-webseed` (`httpseed`) |
| [33](https://www.bittorrent.org/beps/bep_0033.html) | DHT Scrapes | Partial | Our DHT node answers scrape requests (seed and peer bloom filters). Client-side DHT scrape exists in `nt-dht` but the engine does not use it. | `nt-dht` (`scrape`) |
| [40](https://www.bittorrent.org/beps/bep_0040.html) | Canonical Peer Priority | Partial | Implemented in the `nt-net` connect scheduler, which the session does not use yet. | `nt-net` (`connect/priority`) |
| [44](https://www.bittorrent.org/beps/bep_0044.html) | Storing arbitrary data in the DHT | Partial | Our DHT node stores items and answers `get`/`put`. The client side exists in `nt-dht` but is not exposed by the engine. | `nt-dht` (`item`, `node/items`) |
| [46](https://www.bittorrent.org/beps/bep_0046.html) | Updating Torrents Via DHT Mutable Items | Partial | Magnet `xs=` parsing and the DHT lookup exist, but the engine cannot add such a magnet yet. | `nt-metainfo` (`magnet/mutable`), `nt-dht` (`bep46`) |
| [51](https://www.bittorrent.org/beps/bep_0051.html) | DHT Infohash Indexing | Partial | Our DHT node answers `sample_infohashes`. The client side exists in `nt-dht` but the engine does not use it. | `nt-dht` (`lookup`, `node/query`) |

## Not supported

Notable BEPs that nerTorrent does not implement:

| BEP | Name | Notes |
|----:|------|-------|
| [8](https://www.bittorrent.org/beps/bep_0008.html) | Tracker Peer Obfuscation | Deferred BEP. |
| [16](https://www.bittorrent.org/beps/bep_0016.html) | Superseeding | |
| [24](https://www.bittorrent.org/beps/bep_0024.html) | Tracker Returning External IP | The external IP comes from DHT voting and port mapping instead. |
| [30](https://www.bittorrent.org/beps/bep_0030.html) | Merkle hash torrent extension | Superseded by BEP 52. |
| [35](https://www.bittorrent.org/beps/bep_0035.html) | Torrent Signing | |
| [38](https://www.bittorrent.org/beps/bep_0038.html) | Finding Local Data Via Torrent File Hints | |
| [39](https://www.bittorrent.org/beps/bep_0039.html) | Updating Torrents Via Feed URL | |
| [49](https://www.bittorrent.org/beps/bep_0049.html) | Distributed Torrent Feeds | |

## Related protocols that are not BEPs

- **Message Stream Encryption / Protocol Encryption (MSE/PE)**: supported, with plaintext and RC4
  modes and a plaintext fallback (`nt-wire` `mse`).
- **Port mapping**: UPnP IGD, NAT-PMP and PCP (`nt-portmap`).
- **Proxies**: SOCKS5 and HTTP CONNECT for TCP peer connections, HTTP(S) trackers and web seeds
  (`nt-session`, `nt-net`). UDP trackers, DHT and uTP are not proxied: without force-proxy mode they
  run directly, and force-proxy mode turns them off. `nt-net` has a SOCKS5 UDP ASSOCIATE client, but
  the engine does not use it yet.
