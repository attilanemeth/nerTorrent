# nertorrent engine architecture

This document defines the engine architecture.
Numbers marked *(estimate)* are starting points to be tuned with the benchmark harness, not sourced defaults.

## 1. Principles

1. **One owner per piece of state.** Each torrent is owned by a single actor task. No client-wide lock
   (anacrolix stalls for 30 s+ because of one) and no lock held across `.await`.
2. **Every queue is bounded in bytes and pushes back.** When the disk store buffer is full, peer tasks stop
   reading their sockets and TCP flow control slows the sender (libtorrent `max_queued_disk_bytes`).
3. **One session-level scheduler** shares bandwidth, connection slots, disk and announces across torrents.
   Running dozens of torrents is a scheduling problem, not a throughput problem (rqbit #590: greedy torrents starve others).
4. **Disk and hashing are off the network threads.** Transmission's single thread blocks peers on slow disks;
   libtorrent 2.1 moved hashing to dedicated threads.
5. **Measure first.** No reproducible public benchmark of existing engines exists, so the benchmark harness is milestone 1.

## 2. Workspace layout

Protocol codecs and state machines are **sans-IO** (bytes + time in → bytes + events out).
Transport owners in `nt-net` and `nt-session` drive them. Tracker clients, the optional webseed
fetcher and the engine adapter also use the async runtime.

```
nertorrent/                       Cargo workspace, edition 2024
├─ crates/
│  ├─ nt-bencode    zero-copy bencode parser/encoder              (fuzz target)
│  ├─ nt-core       InfoHash v1/v2, PieceIndex, BlockRef, Bitfield, constants, bounded work queue
│  ├─ nt-metainfo   .torrent / magnet, v1/v2/hybrid, file↔piece mapping, merkle trees (BEP 52, 47), torrent builder
│  ├─ nt-hash       Hasher trait, SHA-1/SHA-256 backends (RustCrypto default, ring/aws-lc optional), hasher pool
│  ├─ nt-wire       peer wire codec: BEP 3, 6, 10, 11, 52 hash msgs, 55; MSE/PE
│  ├─ nt-picker     piece picker, block state, streaming deadline scheduler (no I/O)
│  ├─ nt-utp        uTP / LEDBAT state machine (BEP 29)
│  ├─ nt-dht        DHT node (BEP 5, 32, 42, 44, 51)
│  ├─ nt-tracker    HTTP + UDP (BEP 15) tracker client, batched scrape
│  ├─ nt-webseed    BEP 17 piece and BEP 19 range requests and validation, optional HTTP fetcher
│  ├─ nt-portmap    UPnP IGD + NAT-PMP/PCP port mapping (sans-IO)
│  ├─ nt-net        UDP mux (quinn-udp), connect scheduler, bandwidth manager
│  ├─ nt-sockopt    safe SO_RCVLOWAT wrapper for Linux and Android, see DECISIONS
│  ├─ nt-storage    Storage trait, handle-bound pread/pwrite backend, store buffer, file handle cache
│  ├─ nt-resume     resume format, atomic file store and checkpoint scheduler
│  ├─ nt-session    session actor, torrent actors, peer tasks, choker, queue manager
│  ├─ nt-api        public commands, change-based snapshots, alerts, serde types
│  ├─ nt-engine     adapter nt-api <-> nt-session for GUIs: own runtime, torrent list persistence, pause/resume/recheck/reannounce, queue state (`Queued`) and seeding-goal pause, create torrent
│  ├─ nt-sim        deterministic simulated swarm, network/disk fault injection
│  └─ nt-bench      criterion micro-benchmarks + macro harness
├─ apps/
│  ├─ nertorrent-desktop/   Tauri 2 app, static UI (no npm), native dialogs and IPC
│  ├─ nt-ops/              shared UI operations over nt-engine and nt-api
│  ├─ nt-cli/               headless CLI for benchmarks
│  └─ ntd/                  headless daemon with a Transmission-compatible RPC (docs/DAEMON.md)
└─ fuzz/                    cargo-fuzz targets: bencode, wire, dht, tracker, metainfo
```

## 3. Runtime and task model

**Runtime: tokio multi-thread** (work stealing). Reasons: Windows is required (monoio has none, compio is pre-1.0),
peer traffic is very unbalanced (work stealing handles it; Cloudflare Pingora made the same choice), and CPU in a
torrent engine is dominated by hashing, not syscalls. Networking sits behind `nt-net` so a compio backend can be tried later.

The engine starts **its own runtime on dedicated threads** (`worker_threads` = clamp(cores / 4, 4, 16) from `nt_session::Tuning`, `nt --workers N` to override; more idle workers only add wake/park churn, so the minimum stays 4, see DECISIONS). The Tauri app talks to it only
through `nt-api` (commands in, change-based snapshots out).

| Task / thread | Count | Owns |
|---|---|---|
| Session actor | 1 | config, queue manager, connect scheduler, bandwidth manager |
| Torrent actor | 1 per active torrent | picker, verified bitfield, peer list, choker and checkpoint state |
| Peer task | 1 per connection | socket, framed reader, write queue, local request bookkeeping |
| UDP I/O task | 1 per bound address family | shared socket for uTP + DHT + UDP trackers |
| DHT task | 1 per bound address family | routing table, lookups, announces |
| Tracker scheduler | 1 | announce priority queue, per-host limits |
| Disk pool | `std::thread`s, per device | pread/pwrite jobs from a bounded queue |
| Hasher pool | `std::thread`s | SHA-1/SHA-256 jobs from a bounded queue |
| MSE pool | Up to `max_concurrent_mse` `std::thread`s per session (default 4, started on demand) | Encrypted handshake steps on `nt-mse-N` workers |
| Checker | low priority | full rechecks, limited bytes in flight |

Rules:
- Peer tasks claim blocks from the torrent actor **in batches** (a whole piece or several blocks), never one message per 16 KiB.
  If profiling shows actor messaging dominating, the picker (pure data structure) may move behind a tiny-critical-section `Mutex`.
- Async channels use bounded `tokio::sync::mpsc`, sized by bytes in flight. Peers use `try_send`
  so a full channel triggers throttling.
- Disk, hash and MSE pools use the bounded FIFO in `nt_core::workq`. Producers signal one
  sleeping worker when a queue goes from empty to nonempty and no wake is pending.
  A worker taking a job can pass the wake to one other sleeper if there is more
  work. Workers park on a condition variable when idle. Disk and hash pools own their
  byte budgets and close their queues before draining and joining their threads.
  The MSE pool bounds each job's handshake buffers and admits at most `max_concurrent_mse`
  jobs across the queue and workers. A peer awaiting a permit pauses handshake reads.
  Each submission starts at most one worker when admitted demand exceeds the live worker count.
  The maximum supported limit is 64. Session shutdown closes admission and the FIFO, then waits
  for one blocking task to join this session's workers after they drain the FIFO. The shutdown
  timeout bounds the async wait. Concurrent and repeated waits share the same join completion.
- Read-mostly session data (infohash → handle, counters): `arc-swap` snapshots or `DashMap`, not hot-path `RwLock`.
- Each peer task checks its own inactivity and request deadlines and sends keepalives from its
  1 s interval. The torrent actor owns a separate maintenance timer. It runs every second
  while active, paused, or queue-held. A durable, peerless seed or partial seed with no pending
  work can wait up to 10 s, with earlier wakes for retry and resume checkpoint deadlines.
- **Listening and addresses (IPv6 dual stack).** `SessionConfig::listen_addr` unspecified IPv4 (`0.0.0.0`, the default) plus
  `listen_ipv6` (default on) gives a second TCP listener on `[::]` (`IPV6_V6ONLY`) and a second UDP socket on `[::]`, both on the
  same port as the first pair; each UDP socket has its own mux, uTP driver, DHT node (BEP 32: separate v4 and v6 DHTs) and UDP
  tracker client. Without IPv6 on the machine (bind fails) the session runs IPv4-only and logs it. A specific `listen_addr`
  (loopback, a LAN address, an IPv6 one) binds that one address only. Outgoing dials use the socket of the peer's family
  (`Shared::utp_for`, `dht_for`); a session without a listener has only IPv4 UDP sockets, so it dials IPv6 peers over TCP.
  Peer addresses are canonical everywhere (`to_canonical()`: IPv4-mapped IPv6 becomes IPv4); bans and the per-IP rules key IPv6
  hosts by their /64 (`addr::host_key`). Peer sources: PEX `added6`/`dropped6`, tracker `peers6` and the DHT v6 node all feed the
  same candidate list; the IP filter checks both families. Not yet: LSD over IPv6 (`ff15::efc0:988f`), tracker `ipv6=`.
- **Restricted torrent networking.** `SessionConfig::network_interface` selects normal
  routing, an interface name, or an exact local IP. On Linux and macOS the session resolves
  an up interface, binds concrete local addresses, and pins sockets to the OS device.
  Linux additionally requires `/sys/class/net/<interface>/operstate` to read `up`.
  Session and engine startup reject restricted modes where device pinning is unsupported,
  including Windows. An explicit listen IP must belong to the selected interface to open
  TCP or UDP on that address.
  For an IPv4 wildcard, `listen_ipv6` controls both secondary IPv6 sockets. The UDP mux
  carries uTP, DHT and UDP tracker exchanges. Restricted UDP announces and scrapes require
  a bound mux for the tracker's address family. Restricted HTTP trackers and web seeds
  use one unpooled HTTP/1 connection per hop. The socket binds the resolved source address
  and saved interface index and checks that the name still identifies that index before dialing.
  Each hop checks its destination addresses, including redirects. Hostnames use local hosts
  data or direct DNS with the same socket pinning. On Linux, if `SO_BINDTOIFINDEX` returns
  `ENOPROTOOPT`, these sockets use `SO_BINDTODEVICE` and verify the index of the device
  read back from the socket before connecting or sending DNS queries. Restricted sessions
  disable LSD and port mapping and refuse a simultaneous proxy configuration.
- The session monitors the selected binding at startup, every three seconds, and after
  relevant socket errors. A network generation owns its listening sockets and
  cancellation signal. On loss, address change or shutdown the session closes admission to
  tracker and web seed tasks, cancels the generation and drains tracker work, web seed lanes,
  their reservations and its socket services before starting a replacement. The retiring
  generation stays published until the tracker driver drains, so tracker edits can wait for
  pending announces. The final web seed notification may wait for the torrent mailbox after
  the drain. Peers, tracker requests, DHT and web seeds stop with their generation.
  Torrent actors keep their disk state and re-register discovery once
  networking returns. Torrent actors discard tracker sightings and private tracker selections,
  and ignore tracker responses queued by a retired network generation.
- **Incoming uTP admission.** The uTP socket counts half-open, confirmed and closing
  incoming connections against a total cap of 16 per IPv4 address or IPv6 /64. Confirmed
  streams awaiting delivery to the session also use the session's per-host handshake limit
  (8 by default). Delivery releases that pending slot. Removal releases the total slot.
  Loopback is exempt from these two per-host caps, as it is from session handshake admission.
- Hot path: `enum Transport { Tcp(TcpStream), Utp(UtpStream) }` (static dispatch, `Send`-safe). `Box<dyn>` only for rare extension points.

## 4. Data paths

**Download (one block):**

1. The peer task reads into `BytesMut` and decodes each `Piece` payload as a shared `Bytes`
   view without copying. After reserving store-buffer space and before handing the batch to the
   torrent actor, the peer copies each accepted payload once into an independent allocation sized
   to its byte length. Blocks awaiting assembly, hashing or disk no longer pin the larger socket
   receive allocation. A short tail consumes only its actual length in the store budget.
2. The torrent actor claims received blocks in the picker and chooses buffered or write-through storage.
   After all writes land, it verifies a write-through piece in ascending ranges of at most 256 KiB,
   with one range in flight per piece. Padding reads as zeros. The hasher pool updates the piece
   hash and any required per-block smart-ban fingerprints from the same range. A successful verdict updates
   the picker and streaming deadlines, wakes eligible `read_range` callers, and advertises HAVE.
3. A buffered piece from a v1 torrent with a declared piece length up to 256 KiB can use one disk job for SHA-1 verification and, if it passes, the whole-piece write. The session supplies the same zero-padded SHA-1 view used by the hasher pool. Write-through pieces, larger pieces, hybrid and v2 torrents, smart-ban-tracked retries and rechecks use the hasher pool. Buffered v2 pieces hash 16 KiB leaves on arrival and fold them into the Merkle root. Leaf results belong to a single verification generation.
4. Disk workers write file segments with positional I/O. The actor advertises HAVE after verification and successful writing. A failed combined hash returns the original blocks and keeps their store reservation through smart-ban digesting. The actor uses picker attribution, parole retries and bounded smart-ban comparisons against the verified replacement.
5. An abandoned combined job retains its in-flight slot until completion, so a retry cannot race its write.
   Read grants, disk and hash replies, and spill verdicts carry the piece, attempt and range offset.
   Recheck cancels old attempts and drains issued work before it starts a new check generation.
   Relocation lets an accepted spill finish on the old storage, applies its verdict once, and moves
   the piece with the resulting picker state. A cancelled, unverified piece can retry on the installed storage.
6. Checkpoints record a piece only after storage sync. The final flush gates durable completion reported by the CLI.

On Linux and Android, the peer task raises TCP `SO_RCVLOWAT` before reading an incomplete
Piece body once the full header is buffered. The threshold is the remaining wire length
up to 16 KiB + 13. Reads for a new frame, a partial header or other messages use 1.
The threshold stays at 1 while the download limiter blocks reads. TCP EOF
also signals readiness below the threshold. After MSE negotiation, RC4 decrypts the incoming
bytes in place, so ciphertext and plaintext lengths match. A setter error disables batching
if the threshold is already 1 or one attempt to restore 1 succeeds. A failed restore closes
the connection. At the inactivity deadline, the peer task lowers a raised threshold to 1
and lets the normal read loop pick up queued bytes. If the peer is still overdue on the
next tick and the download limiter permits a read, the task checks the TCP socket with a
non-blocking read that bypasses reactor readiness before declaring inactivity. Batching
resumes after a successful read. Request deadlines still use their own clock.

`TorrentHandle::wait_complete` waits for durable completion of the wanted files and can return
while the torrent is queued. `wait_active_seeding` also waits for an active full or partial seed,
including the queue grant after a check.

The engine, torrent actor, metadata watch, and webseed context share one immutable `Arc<Metainfo>`
per published generation. Peer contexts share the exact bencoded `info` buffer through `Bytes`,
including when storage relocation rebuilds the peer context. V1 and hybrid piece hashes borrow
from the `pieces` byte string in that buffer. V2 piece layers are stored separately.

**Magnet metadata:** metadata pieces are detached from socket buffers on receipt. After the
hasher pool verifies the assembled info bytes, the torrent actor can retain the same buffer
using `Metainfo::from_verified_info_buffer`. Pass the full digest for each version in the
dictionary, including both digests for hybrid metadata. If verification used a truncated v2
identity or one digest of a hybrid, carry the full required digests out of the pool along with
the successful verification result. The verified parser validates the layout and resource limits
without hashing the info dictionary again. Adoption publishes the completed generation after any
required piece layers have been verified. A magnet held for file selection publishes this
generation before binding storage. Other magnets publish it after the output paths are reserved.

**Hybrid swarms:** a torrent with verified hybrid metadata registers both 20-byte swarm IDs.
A single-topic magnet adds the second route on adoption and keeps its original session handle.

For BEP 9 metadata, the torrent actor tracks each peer's advertised size and assembles one
candidate at a time. Three rejected requests without an accepted piece, or a request timeout
without progress, backs off that source for 60 seconds. If the active size stalls and another
size is available, the actor rotates through the candidates. The hasher pool verifies the
assembled dictionary against the magnet's info hash before adoption.
The tracker scheduler adds a second swarm to the existing registration, sharing its announce
limits and preserving the first swarm's tracker sessions. DHT and LSD also enroll the second
ID when discovery is active. Private torrents disable DHT and LSD. A magnet checks for a
saved info dictionary before enabling either discovery source.

**Hybrid pieces.** The picker and streaming scheduler request the full v1 piece, including
BEP 47 padding. Upload requests from either swarm can span pad ranges, which storage
serves as zeros. SHA-1 covers the full piece with pad ranges zeroed in memory and on
storage read-back. When the v2 hash is available, the hasher pool also checks the Merkle
root over the real file bytes. Both checks must pass for shared availability. If just one
passes, the torrent stops with an inconsistent metadata error and leaves the piece missing.
A pure v2 torrent uses per-file piece lengths. A pure v2 client in a
hybrid torrent's v2 swarm may reject requests that include padding.

**BEP 52 hash exchange:** a v2 magnet with missing piece layers stays in `FetchingMetadata` with
peers connected. `PieceLayerFetcher` schedules bounded hash requests and correlates replies with
live requests. The hasher pool verifies proofs against each file's pieces root. An invalid proof
disqualifies the fetcher's connection key even if verification finishes after disconnect. The session
bans the address when it can still identify it. Authenticate cached layers on load. For serving,
build per-file `HashTree`s on the hasher pool and share the completed `HashServer` with peer tasks.
Reject unsupported ranges and requests before the server is ready. Apply per-peer request and reply
limits. Hybrid magnets use v1 piece hashes for multi-piece files with unavailable v2 layers.
A v2-only `.torrent` missing required layers is rejected.

**BEP 6 Allowed Fast and Suggest Piece:** with the Fast extension negotiated, each peer task sends
`allowed_fast_set` (k = 10, from the peer's IPv4 address; v4-mapped IPv6 counts as IPv4, real IPv6
gets none) right after the have-state, only for pieces we have; the rest follows as we get them.
Requests for advertised pieces are accepted and served while the peer is choked, and survive our
choke (all other queued requests are rejected as before); they use the normal read, budget and
upload-limiter path. In the other direction the peer task keeps up to 256 advertised pieces
(range-checked against the metadata), keeps requests for them outstanding across a remote choke,
and while choked asks the torrent actor for `WantAllowed`, which picks from a mask of the
advertised pieces the peer has and we need (no picker change). The unchoked path is unchanged.
`SuggestPiece` is ignored (see DECISIONS).

**Upload (seeding):** batch queued requests for a piece into one disk job per run. Use the OS page
cache and a shared `Bytes` cache of disjoint windows (at most 8 per piece). A cold miss reads ahead
within the piece up to 256 KiB and at most 16 times the requested bytes. Later misses grow the window
by the piece's demand credit (4 × bytes served − bytes read, forward from the request) up to a
quarter of the cache, so a streamed or widely requested piece is read in a few large reads while
the bytes read for a piece stay within a small multiple of the bytes served. Sparse requests that do
not fit in the window read only their requested extents. Concurrent misses can share a read, and evicting a bound
handle invalidates that storage's cached upload reads. Use per-peer send-buffer watermarks (high
500 KiB, low ≥10 KiB scaled by rate).
Seeding and finished torrents dial candidates too (a seed in a seed-heavy swarm is rarely found by
leechers), but gently and behind the downloads: no dials at all while a download reports starvation, at most 5
per tick, and none once the torrent has `2 × upload_slots` live peers that are not seeds (`max_peers_per_torrent`
stays the hard cap). They never report starvation themselves and keep only the minimum fair share when a download
is starved. They skip addresses known to be seeds (PEX seed flag, or a connection whose peer sent every piece or
was upload-only; cleared when a later connection shows a leecher) and look at them again after 15 minutes.
When a file selection makes a finished torrent download again, seeds deferred by this rule become
eligible immediately and connection failure backoff still applies.
Paused, queued and errored torrents do not dial.

**Create torrent (`nt create`, app dialog):** `nt-metainfo` holds a sans-IO builder (file list, piece size, trackers,
web seeds, private flag, v1 / v2 / hybrid). It takes piece and leaf hashes from the caller and emits the info dict
and `.torrent` bytes. The reader runs on the disk pool and hashing on the hasher pool, never on tokio workers.
Reads are byte-bounded, progress is reported and the job can be cancelled. Default piece size scales with total
size (about 1000–2000 pieces, 16 KiB–16 MiB, a power of two). Hybrid pads files to piece boundaries (BEP 47 pad
files). Optionally the created torrent starts seeding from the source path without re-checking.

**Storage:** use positional I/O on the disk pool. Bind the caller-selected save root with
`nt_storage::bound::SaveDirectory` and prepare the layout with `StorageLayout::output_path_keys_in`.
Preparation runs on the caller's thread for synchronous adds and on a blocking worker for
`Session::add_torrent_async` and resolved magnets. Reserve all `PreparedLayout::keys` atomically
before running I/O through `BoundFileStorage`. Keep reservations through queued and running storage
jobs and flush before releasing them. One session-wide `BoundFilePool` budgets cached payload handles.
When full, it reclaims the least recently acquired idle, clean handle across all storages.
Borrowed handles stay cached through I/O. Dirty handles become eligible after successful sync.
When no slot can be reclaimed, I/O uses a temporary descriptor and writes sync it before closing.
BEP 47 symlinks are virtual unless the layout opts in (`StorageLayout::with_symlinks(SymlinkPolicy::Create, ..)`). `BoundFileStorage::create_symlinks` / `remove_symlinks` run on a disk worker: targets are
validated layout paths, links are published exclusively through the bound directory handles, nothing
is overwritten, and removal unlinks only owned links, re-verified with no-follow stat, identity and link text. Ownership
is exported as a bounded `OwnedLinks` record that the caller persists atomically in the state dir and
re-imports (validated against the layout and disk). Ownership covers only links we created: a missing or
unreadable record owns nothing, and an identical pre-existing link is never adopted, including at relocation. Windows creates
links when the symlink privilege is held and skips them otherwise. See DECISIONS.md.
**Session wiring (opt-in, default off):** `SessionConfig::symlinks` (per torrent `AddTorrentOptions::symlinks`;
engine setting `EngineSettings::create_symlinks`, off by default, no `nt-api` change) selects
`SymlinkPolicy`. With `Create` the layout is built `with_symlinks`, and the torrent actor submits a
`FileCheck::Symlinks` job to the disk pool when the wanted payload is complete (download finished, or an
initial check, restart or recheck that ends complete), never on a tokio worker. Errors are logged and counted
(`TorrentStats::{symlinks_created, symlinks_skipped, symlink_errors}`), never fatal. After every change the job
writes the `OwnedLinks` record atomically to `<state_dir>/resume/<info-hash>.links` (an empty ownership deletes
it); the record is imported when the storage is bound, on the add or adoption blocking thread, before any
creation, removal or move. Without a state dir ownership is in memory only (links are orphaned after a
restart). `TorrentHandle::remove_symlinks` unlinks owned links and drops the record.
Under the `Skip` policy it uses the saved ownership record. Link jobs continue past
individual failures and report the first error with partial counts. For a journaled engine
deletion, the disk pool captures link ownership from live storage or the saved record and
records the corresponding filesystem identities. The live actor quiesces link creation
before cleanup. Live cleanup and startup replay both remove only journaled owned links
whose identities and relative targets still match under the verified save directory.
Every `Remove` cleans up the torrent's session state after shutdown. The session waits,
within its bounds, for the last checkpoint, link jobs and other state writes. A pending
deletion preserves its `.links` sidecar if cleanup fails. Payload and links are only removed
by delete-with-files. Sidecars use the torrent's
original wire ID. A registered hybrid counterpart protects the shared checkpoint by wire ID,
including when the removed magnet only knows one half of the hash. A move carries ownership
with the files, rewrites the record afterwards (moved or rolled back), and its reply waits for that.
The default `SessionConfig::preallocation` is `Sparse`: missing payloads are created exclusively
on first write and extended to their declared length. `None` lets writes grow the file and permits
checkpointing partial lengths. Both modes create wanted empty files during the initial check.
`Full` reserves space for wanted missing or short payloads on the disk pool, after scanning existing
data and before downloading or seeding. Payloads already at their declared length retain their
existing allocation. Unsupported filesystems fall back to sparse allocation and log the fallback
count once per torrent. An allocation failure such as ENOSPC puts the torrent in `Error` and names
the affected file; a recheck clears that error and allocates again. Exact length verification gates completion in every mode. The session selects the
mode when a torrent or magnet is added and carries it through magnet metadata adoption and relocation.
A per-torrent mode overrides the session default. The mode is fixed when the torrent is added (the session value is
read then); changing `SessionConfig::preallocation` later affects only torrents added afterwards, and files
already at their declared length are never touched. Skipped files are never allocated; a file unskipped under `Full`
is allocated by the next preparation pass or, at the latest, reserved in full on its first write on the disk pool.

- **Containment (M3).** Open torrent-controlled directories and payloads relative to directory handles
  with `O_NOFOLLOW` on Unix and reparse-point rejection on Windows, including on reopen. Accept only
  regular payload files. The caller selects a trusted save root. A local actor with write access to
  that tree can move an open file, and the final validation cannot undo earlier writes.
- **Path collisions (M4, L2, L10).** Validate components before constructing paths. Reject traversal,
  separators and NUL. Sanitize Windows-invalid characters and trailing dots or spaces, and prefix
  reserved device names, including superscript `COM`/`LPT` variants. Compare sanitized components
  using canonical Unicode case folding and NFC. Reject duplicate outputs, file/directory overlaps
  and inconsistent spellings of shared directories within a layout. Warn on dot-prefixed output paths
  under a home-directory save root. Virtual padding has no output path.
- **Cross-torrent reservations (M5).** `OutputPathKey::conflicts_with` checks file identity, the
  root-relative path and the path from the deepest existing parent. The session table is indexed: keep separate maps for `ordered()` and `ordered_anchor()`, each
  grouped by directory identity and ordered by component sequence. Look up every proper prefix for
  ancestors, then seek to the inclusive lower bound and scan the contiguous matching-prefix range
  for equality and descendants. A single predecessor can miss an ancestor. Also look up file identity
  across all roots. Include identities published after lazy creation, using live keys while index
  updates are pending. The union of these checks must match `conflicts_with`.
- **File identity and durability (M15).** Reject aliases within a layout, check the reserved identity
  on reopen and require exactly one hard link for writes. Recheck can read an overlong file within
  the payload range. Writes refuse it, and the flush and seeding length checks enforce exact lengths.
  Create wanted empty payloads and run `VerifyLengths` on the disk pool before seeding. Sync the descriptor
  that accepted the writes, retaining cached dirty handles through sync and syncing temporary handles
  before close. Flush reopens changed paths separately to validate identity and length and returns any
  earlier writeback error. A full Recheck after a writeback error drains the old I/O, verifies
  the save root, retries data sync, and makes a fresh storage instance over the same reservations
  before hashing. The incremental sync threshold defaults to 128 MiB per torrent (`--sync-mib`).
  Bound storage probes the save-directory handle at bind time on macOS and Linux. On Windows,
  opening the save directory refreshes the `sysinfo` disk list once and caches the classification of
  the longest mount-point prefix of the canonical path. The probe recognizes HFS+, FAT and exFAT on
  macOS, HFS/HFS+, FAT and exFAT on Linux, and FAT, FAT32 and exFAT on Windows. These filesystems
  disable byte-threshold sync unless preallocation is `Full`. Unknown filesystems, unmatched mounts
  and probe failures use the configured threshold. Checkpoint and completion flushes still provide
  durability.

Queued disk reads have a separate byte cap (`DiskPool::with_read_queue_bytes`, default 256 MiB).
Verification uses exact-sized buffers reserved before allocation and held through hashing. Pure v2
checks read the real file bytes. Hybrid checks update SHA-1 over the padded bytes and the Merkle
digest over the real bytes from the same read. Initial checks keep their per-torrent
`check_cap` and whole-piece fast path when the piece fits their read headroom. Larger initial reads
use ranges of up to 256 KiB. Bound storage opens the first non-padding file before allocating,
so a missing first payload file fails without allocating the range.

Spill read-back acquires a session-wide verification budget of `min(4 MiB, read_limit)` before
the StoreBuffer, and both permits follow the range to its last payload owner. A positive store
smaller than a block clamps the range to store capacity. Spills with a positive store can
read one range ahead of the ordered hash. Both ranges use the same budgets. The hash releases its
range independently of the prefetch grant, and the next prefetch joins the back of the ready queue.
With a zero-byte store, prefetch is disabled and spills and initial checks share one 16 KiB slot,
charged in full even for a short tail. The actor has at most one abortable FIFO waiter, and a
blocked initial check joins that queue after the immediate fast path.
Web seeds reserve a complete block before fetching its fragments. An unlimited seed reserves
the shared store. A rate-limited seed reserves its staging budget and moves the completed block
to the store.

The verification pass computes fingerprints only for smart-ban-tracked pieces, including solo
retries. When an untracked check genuinely fails its hash, the actor keeps the completed spill,
sender map and picker Hashing state until a second pass finishes. That pass computes fingerprints
(or, for a solo sender whose address was confirmed when verification started, only confirms the
digest before a direct ban) and repeats the piece hash over the same normalized bytes. Both hybrid digests must match the
first pass. A digest mismatch, short read or unreadable range discards the evidence and reopens
the piece without peer attribution. A hybrid hash disagreement on the verification pass fails
the torrent. A verified retry compares its fingerprints with remembered failed blocks.

A pass that computes fingerprints reserves eight bytes per 16 KiB block (rounded up for a short
tail). The actor caps live fingerprint storage at 128 KiB, enough for a maximum-sized piece.
Callbacks identify the piece, attempt, pass and offset. On `EMFILE` or `ENFILE`, the affected
range releases its permits and retries the same pass and offset with the hash and fingerprints
intact. Relocation drains both passes on the old storage. Recheck and other cancellation paths
discard partial evidence and buffered ranges and drain outstanding callbacks.
`spill_readback_bytes` counts the logical piece length once per terminal attempt, including read errors.

## 5. Protocol algorithms

- **MSE/PE:** the default `EncryptionPolicy::Enabled` uses `mse::Policy::PreferPlaintext` for an
  obfuscated handshake with a plaintext payload when the peer permits it. Use RC4 when the peer
  requires it or when the local policy is `Required`. Diffie–Hellman runs on the dedicated MSE pool.
  The job holds a permit while queued and through execution, and returns its result over a oneshot.
  A cancelled handshake's queued job is skipped when dequeued. If the job already started, it
  keeps its permit until it finishes.
  An outgoing MSE attempt falls back to a fresh plaintext connection (policy `Enabled` only, never
  `Required`) at once when the peer replies with a plaintext handshake (the 20-byte prefix
  `0x13 "BitTorrent protocol"` within the first 96 bytes), or when no 96-byte DH key arrives within
  `SessionConfig::mse_key_timeout` (default 4 s, must be non-zero). The rest of the MSE handshake keeps
  `handshake_timeout`.
- **Piece picker:** Keep one shuffled availability order (`availability * 2 + !partial`).
  A back-index supports HAVE updates and a sparse priority index selects `High`, then `Normal`
  (the default), then `Low`. Rarest-first, startup randomisation for the first four pieces and
  the preference for finishing partials (when partials exceed 1.5 × peers) apply within a priority.
  Endgame duplicates also iterate by priority, with default limits of two requesters per block
  and 16 duplicates per peer, with cancellation after delivery. `Skip` suppresses all new
  requests, including parole and restored partials. Existing requests may finish. Completion
  counts verified wanted pieces, and the have bitfield includes every verified piece.
  Use `Picker::with_short_pieces` for per-file v2 tails of pure v2 torrents only. Virtual padding
  aligns v2 files in storage, and requests and verification use the real piece length. A hybrid
  torrent uses its padded v1 geometry for every peer (only the last piece may be short), and
  requests into pad ranges are served as zeros.
- **Streaming:** Pull from the separate deadline scheduler before the regular picker. It reads
  the picker's current priorities to exclude `Skip`. Free slots consider the optional blocking
  piece first, then current deadlines in order, then overdue ones. Verifying the piece or
  removing its deadline clears the override. Existing streaming reservations may finish after
  a change to `Skip`.
- **Request pipelining:** slow start (+1 per piece received, exit when rate gain < 10 kB/s), then
  `rate × 3 s / 16 KiB`, clamped to `[2, min(500, peer reqq)]`. Accept up to 2000 incoming requests.
  One timeout timer per peer, reset on any block; on timeout cancel the most recently requested block.
- **Choking:** each torrent actor owns a rate-based choker. `SessionConfig::upload_slots` caps its
  regular grants. With a waiting interested peer and spare bandwidth capacity, one extra optimistic
  grant probes choked peers on a 30 s interval, weighting new connections three to one. Zero regular
  slots disables both grants. Leeching ranks by bytes received in each 15 s round and deprioritizes
  snubbed peers. Full and partial seeds use round-robin turns of 20 piece-equivalents of payload sent
  or 60 s, when a replacement is waiting. The actor fills vacant slots on interest changes and
  disconnects persistent flappers with `FlapGuard`. Refills preserve eligible holders, and regular
  reranking protects grants younger than one second. Loss of eligibility or bandwidth capacity can
  revoke a grant sooner. Eligibility requires an active torrent with verified data and a connected,
  interested peer. [BEP 21](https://www.bittorrent.org/beps/bep_0021.html) `upload_only` peers are excluded.
  The lower of the torrent and session upload limits further caps regular and optimistic grants:
  budget one 16 KiB block per grant per 15 s round, allowing one regular slot at any positive rate
  and zero at a zero rate. The bandwidth manager still arbitrates and meters actual writes. The
  optimistic holder is exposed through session peer detail and `PeerSnapshot.flags.optimistic`.
- **Connections:** the session enforces a global connection budget. Due retries rejoin the normal
  candidate path under each torrent's soft cap and per-tick dial rate. The planned shared
  token-bucket scheduler picks the neediest torrent first, then candidates by BEP 40 priority,
  fail count and source.
  The torrent actor can hold an already routed incoming socket for up to 2 s while awaiting a queue
  grant. It holds up to four per torrent and up to one quarter of the session's connection budget
  (minimum one, maximum 16) across torrents. Held sockets retain their normal connection permit.
  The socket buffers provide backpressure while they wait. Activation runs the usual peer
  admission checks. User pause and shutdown close held sockets, as does expiry.
  Verified seeds separate discovery readiness from transfer admission: a standby seed stays
  advertised and accepts incoming demand without occupying a transfer slot. A transfer hold
  gates dialing and uploads rather than pausing the seed's tracker registration. Incoming
  demand wakes the queue policy immediately and can replace the least-recently-used idle
  holder. Active uploads remain protected during ordinary idle reclamation; explicit
  limit reductions can drain them to enforce the new limit. A fixed five-second
  negotiation lease begins when admission takes effect. Repeated interest alone
  does not extend that lease. Replacement grants wait for the actor's held-state
  publication and completed peer-write barriers. The queue task remains responsive
  while these releases finish.
  Seed pressure diagnostics are session-wide and rate-limited to once per minute. They
  distinguish the configured transfer limit from the number of available seeds and estimate
  the slots needed for current protected transfers plus pending demand.
- **Bandwidth:** hierarchical token bucket (global → torrent → peer), refilled on a 100 ms tick by one owner;
  peers pay for the bytes they just read or wrote with grants of up to 64 KiB (see DECISIONS); TCP and uTP share the bucket; DHT has its own cap.
  Limited web seed lanes stream one GET per planned range and request up to 16 KiB of quota before
  each body read. Each received chunk is counted immediately. Any bytes in excess of the grant
  are charged to the same buckets. Overage beyond a torrent's share reduces its future weighted
  grants while others are waiting, even if the chunk arrives after a refill or the web seed opens
  a new range. A late chunk leaves the current waiters' usable credit available. Backlogged
  torrents retain the usable part of their remaining shares across limit changes. They can also
  use free credit as soon as another torrent releases its share. Short reads restore unused
  reserved credit before repaying global overage debt. Unlimited lanes skip the quota requests.
  A zero rate cancels the affected lanes and admissions, returning their byte reservations and
  picker claims. The seed plans fresh ranges on resume. The HTTP deadline excludes quota waits.
  Requested torrent limits persist even when the bandwidth tree cannot admit another group.
  `Session::set_limits` and `TorrentHandle::set_limits` take `Option<u64>` bytes/s per direction.
- **UDP:** one socket per address family via `quinn-udp` (GSO/GRO, batched I/O, graceful fallback); demux by first
  byte (`d` = DHT bencode) and uTP connection id. Keep uTP send batches small so LEDBAT delay samples stay accurate.
  On Linux, a rejected `recvmmsg` switches that socket to single-message receives while preserving any GRO strides.
  Each mux keeps one 64 KiB slab per receive slot plus at most 32 spare slabs. Payloads borrow a slab when a spare
  can replace it. With all spares retained by consumers, new packets use compact copies charged to their class queue.
  On macOS, `quinn-udp` 0.6.3 keeps the public single-message socket APIs. Its optional fast path saves syscalls
  through the private `sendmsg_x` and `recvmsg_x` APIs, which require an unsafe runtime opt-in and OS compatibility
  checks. Enabling the Cargo feature alone leaves batching disabled.
  uTP queues and retransmits `Bytes` slices. Its encoder copies each DATA payload once into the contiguous
  buffer accepted by `quinn-udp`. Drivers can reuse that buffer with `poll_transmit_into`.
- **uTP:** incoming SYNs default to 64 half-open slots globally, four per source IP, a 3 s lifetime
  and one STATE retransmit. Overflow challenges have a separate bounded queue. A source using the
  challenge path stays there while its challenge is live. ACK every second in-order DATA packet or
  after 5 ms, with immediate ACKs for gaps, FIN and meaningful window changes. Outgoing DATA can
  carry a pending ACK. Preserve the arrival delay sample for LEDBAT. A zero timer disables delays.
  Each uTP connection starts at its PMTU payload floor (at most 1212 bytes). A padded DATA probe carries
  only stream bytes that fit the floor, so a lost probe can be retried unpadded with the same
  sequence number and bytes. Only an ACK of the padded probe raises the DATA limit. Derive the probe ceiling
  from the link MTU and actual IP header length.
  On non-loopback paths, the session uses a 1500-byte link MTU when `UdpSender::may_fragment()` is true.
  With fragmentation disabled, the session can probe up to 16 KiB of DATA payload. The mux reports
  socket message-size errors with the destination and UDP payload length. Each class retains the
  newest 64 reports. A rejected probe's unpadded retry is immediately eligible for transmission,
  and the search stays below the rejected size. At or below the confirmed size, two reports of
  the same size are required to fall back to the safe floor, lowered if that size was also rejected.
  If sequenced DATA exceeds the new path limit, reset the stream so its bytes can be sent on a
  replacement connection with fresh sequence numbers.
  After two timeouts of the same already-sequenced DATA packet above the floor, use the floor for new DATA.
  On its third timeout, or if the configured retry budget is exhausted earlier, send RESET and expose
  `ResetReason::PmtuBlackHole` through `Connection::reset_reason()`. Retransmissions preserve the original
  sequence and byte range because the original DATA may have arrived and its ACK may have been lost.
  Before reaping a black-holed connection, the session reads `Connection::pmtu_retry_config()` and
  stores it in a bounded, expiring table by remote endpoint. An eligible outgoing stream propagates
  `PmtuReset` for immediate redial without a connect-failure penalty. The first retry starts at the
  floor with the last known probe ceiling. A second black hole earns one floor-only retry. Subsequent
  failures get no immediate retry while the entry lives. Apply remembered settings before sending DATA.
  The session's loopback probe ceiling is 16 KiB of payload.
- **DHT:** the session uses one `DhtDriver` per UDP socket and address family. The owner polls at startup, after input
  and on the driver's next deadline. Start lookups once open discovery is allowed, probe saved
  contacts with their known IDs, and supply DNS bootstrap results asynchronously with
  `set_bootstrap_nodes`. Cold lookups use eight parallel queries and a 2 s transaction timeout by
  default. Rate-limit peer PORT probes through `add_node`. The driver owns lookups,
  jittered announces around 15 min and an 8,000 B/s send budget. A BEP 42 vote needs agreement from
  two distinct public reporter networks by default (IPv4 /16 or IPv6 /48). The session uses the
  confirmed IP to rekey once in place with `set_external_ip`. `Out::ExternalAddress` is a stats hint.
  Save good contacts in `dht.dat` every 15 min and at shutdown when a state directory is configured.
  The DHT driver schedules regular torrent lookups every 15 min with jitter. A torrent actor may
  request an early lookup at most every 30 s while unfinished and below five peers plus candidates.
  Routing entries (including replacements), restored contacts and lookup candidates are limited
  to one per IPv4 address or IPv6 /64. Lookups accept up to 24 peer values per response and one
  value per host in each response. DHT replies and PEX share local endpoints only with requesters
  of the same scope.
- **Dual-stack DHT (BEP 32):** `nt_dht::driver::DualStackDhtDriver::new` takes an IPv4 and an IPv6
  `DhtDriver`. It dispatches datagrams by canonical source address, polls both on the caller's clock,
  and returns `DualStackOut` (family-tagged `Out`s, plus merged lookup results). Call `track` for
  each desired family and use `driver(family).routing()` to inspect its table. `start_get_peers` and
  `start_announce` run one merged lookup over both families and report deduplicated `Peers` per
  endpoint family and a single `LookupDone`. Each family owns its routing buckets, refresh,
  bootstrap, transactions, announce schedule and peer store. Both families share one upload budget,
  inbound query admission, the reply queue's byte allowance and write-token rotation (the lower
  configured limit applies; tokens stay bound to the requester IP). The caller binds and
  drives the sockets. Session socket integration is a separate task.
  Bootstrap `find_node` asks for `n4` and `n6`. A matched reply can seed the sibling family's
  bounded probe queue, and a contact enters that table only after it answers a probe. Steady-state
  lookups request their own family by default. Each family uses its existing BEP 42 ID rule and
  issues tokens bound to the source IP. Announcements store the source family and advertised port.
  `want` selects the `nodes` and `nodes6` reply fields and defaults to the requester's family.
  Peer values default to the requester's family. An explicit `want` with both flags also opts into
  mixed peer values in the dual-stack driver, an extension of BEP 32's same-family sending guidance.
  The KRPC decoder accepts mixed 6-byte and 18-byte peer records, ignores unknown `want` strings,
  and rejects ill-typed `want` fields and malformed compact lengths. Standard replies remain within
  1024 bytes. Existing BEP 44 size limits still apply to item traffic.
- **Trackers:** run announces through the shared scheduler with per-host limits and
  response intervals clamped to 2 h. Public torrents default to one working tracker in each tier.
  The scheduler applies tier fallback to private torrents and magnets with unknown privacy,
  sharing one selected tracker across both swarms of a hybrid.
  A magnet uses the public policy once its verified metadata confirms it is public.
  The session's interval floor defaults to 60 s. Register a tracker
  after a successful `started` announce. Cap distinct supported announce URLs at 128 per torrent by
  default (`SchedulerConfig::max_trackers_per_torrent`). Check the destination policy for each URL.
  UDP announces carry the URL path and query through the mux. UDP connection IDs and scrape batches
  are shared by endpoint. `TrackerPolicy` permits a non-public `/announce` without a supplied
  query by default. Other local tracker URLs and local HTTP scrapes require the local opt-in. Check DNS
  results and IP literals on every HTTP redirect hop, strip fragments and disable environment proxies.
  A public or unknown responder ends local redirect permission. Use `announce_with_source` to classify
  the tracker by the final HTTP responder, with the URL host as the session fallback when the source
  is unknown. Filter non-public peer addresses from public discovery sources. Log only the tracker
  origin (scheme, host and port). Failed announces and scrapes log at WARN with the short
  wire info hashes and reason. Tracker-supplied rejection text is reduced to a fixed label.
  The driver logs the first occurrence per configured tracker
  URL, operation and reported reason, then logs at most once per five minutes with a repeat
  count while the key stays in its bounded cache. The desktop writes these events to
  `nertorrent.log` in Tauri's app log directory on a dedicated thread, with a 2 MiB limit
  and one rotated file. It drops records when the bounded queue is full.
- **Private torrents (BEP 27).** The scheduler keeps one active tracker URL for the torrent,
  including both swarms of a hybrid. Each swarm can announce on its own schedule while the
  endpoint remains selected, even when the tracker rejects its sibling. After a tracker fails
  and another is selected, the torrent actor closes every existing connection and in-progress
  dial, clears learned addresses and retries, and accepts peer lists from the new generation.
  Tracker-list editing (#368) can reuse the actor's `reset_private_tracker_peers`.
  The address book uses compact tracker masks per address and swarm, so a tracker can
  authorize an address also seen through another source for that same swarm. DHT, PEX, LSD,
  manual peers and magnet `x.pe` cannot authorize an outgoing connection. Once a magnet
  authenticates `private=1`, the actor stops DHT and LSD, disables PEX, and retires outgoing connections
  and candidates that lack a sighting from the selected tracker for their swarm. Cached info
  dictionaries are checked before the first outgoing attempt or announce. A magnet's original
  wire ID remains its tracker registration key after it joins the other swarm.
  New incoming connections use the usual handshake and admission rules, including after a
  tracker switch, as in libtorrent and qBittorrent. A dial back requires a tracker sighting.
  [BEP 27](https://www.bittorrent.org/beps/bep_0027.html),
  [libtorrent incoming admission](https://github.com/arvidn/libtorrent/blob/v2.0.11/src/torrent.cpp#L7304-L7449),
  [qBittorrent incoming settings](https://github.com/qbittorrent/qBittorrent/blob/release-5.1.2/src/base/bittorrent/sessionimpl.cpp#L1888-L1910),
  [qBittorrent tracker replacement](https://github.com/qbittorrent/qBittorrent/blob/release-5.1.2/src/base/bittorrent/torrentimpl.cpp#L638-L661).
- **Tracker and web seed TLS.** Unrestricted and proxied HTTP use reqwest clients built through
  `nt-net`. The platform verifier is preferred. If the system CA store cannot be loaded, the same
  transport settings are applied to a client using the bundled Mozilla trust anchors and their
  name constraints. Certificate errors during a request still fail that request.
  Restricted HTTP uses a request-owned Hyper HTTP/1 driver, the URL host for TLS verification
  and HTTP/1.1 ALPN. Linux uses the same local platform CA bundle as reqwest. macOS evaluates
  the system TLS trust policy with issuer and revocation network fetches disabled.
  The same bundled fallback applies only if the verifier fails to initialize.
- **Tracker scrapes.** `SessionConfig::tracker_scrape_interval` sets the base interval for
  scraping active trackers after a successful announce. It defaults to one hour.
  `Duration::ZERO` disables scrapes. The scheduler applies a 10-second floor to nonzero
  values and honors each HTTP(S) endpoint's `min_request_interval`, capped at 24 hours.
  The session waits for each batch's result before sending another to the same endpoint.
  HTTP(S) scrapes use the announce client's proxy and destination policy. `force_proxy`
  disables UDP scrapes.
- **Webseeds (BEP 19):** use `nt-webseed` to map picker blocks into bounded file-relative HTTP ranges
  and validate status, encoding, `Content-Range` and exact body length. Accept `200` for a whole-file
  request only. Blocks connected by coalesced ranges share a byte reservation for their combined
  size, taken before issuing requests. Each group fits the peer reservation limit. Unlimited groups
  reserve the shared store. Limited groups reserve up to 8 MiB of session-wide staging space in
  total, then take a store reservation once every block in the group is complete.
  A store smaller than one block requests one block per batch and charges `min(block length, store capacity)`; short blocks can fit concurrently, and a zero store grants empty permits. Continuation
  ranges can finish while new reservations wait. The actor receives the fetched-byte
  permits and uses the peer block admission, piece hashing and ban path. Local padding bytes are
  released at handoff. Disable environment and system proxies, check DNS
  results and IP literals on every hop, and bound response bytes, redirects and request time. The
  standalone `nt_webseed::fetch::Fetcher` defaults to `AddressFilter::PublicOnly`. `AllowIp` adds one
  trusted IP and `AllowLocal` adds loopback, private and link-local destinations. In both modes a public
  or unknown responder restricts the remaining hops to public destinations. The session drives web seeds
  through this `Fetcher`, with `AllowLocal` for a local-only session or `webseed_allow_local`.
- **HTTP seeds (BEP 17):** `nt_webseed::httpseed::Request` builds a piece GET from a
  `Metainfo::http_seeds` endpoint. It takes inclusive piece-relative ranges and uses the v1 info
  hash for v1 and hybrid torrents. It rejects v2-only torrents. `Fetcher::fetch_httpseed` shares
  the destination checks, redirect policy, byte budget, deadline and unrestricted web seed pool. It returns
  exact-length HTTP 200 data or a typed delay from the ASCII decimal HTTP 503 body. The delay
  is clamped to 1–3600 seconds and the retry body is limited to 20 bytes within the fetcher limits.
  Each fetcher keeps a 32-entry LRU keyed by seed URL for successful 301/308-only chains.
  On reuse it rechecks the target address policy and DNS for direct connections. Targets whose
  query ends with the forwarded piece parameters can serve a new request with its own parameters.
  Opaque targets are reused for identical parameters. A blocked target, transport failure or permanent response
  evicts the entry and retries the original URL once within the same redirect and deadline limits.
  The caller schedules retries and verifies piece hashes. Session scheduling currently supports BEP 19.
- **Proxy (SOCKS5 / HTTP CONNECT, `nt-session/src/proxy.rs`, `SessionConfig::proxy`, engine
  `EngineSettings::proxy`):** one proxy for peers, HTTP(S) trackers and web seeds, each switchable.
  *Peers:* every outgoing TCP dial is tunnelled with `nt_net::socks5::connect` or
  `nt_net::http_proxy::connect`, target = the peer address; the IP filter, connection admission and
  connect rate run before the dial exactly as for a direct one, and a proxy failure is an ordinary dial
  failure (reconnect backoff). While peers are proxied, outgoing uTP and holepunch connects are off
  (they would be direct); incoming connections are still accepted. *Trackers and web seeds* use
  reqwest's proxy support (`TrackerClient::new_with_proxy`, `Fetcher::with_proxy`): an HTTP proxy gets
  the absolute-URI form for `http://` targets and `CONNECT` for `https://`; SOCKS5 gets `CONNECT` with
  the host name (`socks5h`), so the proxy resolves it. **SSRF policy** applies to the target, never to
  the proxy (which may be on loopback or the LAN): literal IP targets are checked as without a proxy;
  host names cannot be checked against their DNS answer (the proxy resolves them; trusted by
  configuration); the connection's peer address is the proxy's, so a redirect never inherits local
  permissions from it. The proxy host is resolved once at start; an unusable proxy config (no host or
  port, half a credential pair, `force_proxy` without a proxy) fails `Session::new`. *UDP:* UDP
  trackers, DHT and uTP are not proxied (UDP ASSOCIATE is a follow-up) and without `force_proxy` they
  run direct and show the real IP. Proxied peer connections suppress the DHT handshake bit, port
  message and direct port probes. **`force_proxy`:** implies all three flags, drops the TCP listener
  (no incoming), and turns off uTP, DHT, LSD, UPnP/NAT-PMP, holepunching and UDP trackers; nothing
  else dials. Credentials are redacted in every `Debug`, never logged, and a rejected login is logged at
  most once a minute. No `nt-api` change.
- **Holepunch (BEP 55):** `nt-wire::holepunch` holds the codec and the sans-IO `Relay`, `Target` and
  initiator machines; `nt-session`'s `torrent/holepunch.rs` is the policy. `ut_holepunch` is local
  extension id 5 (1 `ut_metadata`, 2 `ut_pex`, 3 `lt_donthave`, 4 `upload_only`), advertised only when
  `enable_holepunch` is on, uTP is up and the torrent is not private; PEX marks such peers with flag
  0x08. **Relay:** a rendezvous from a connected peer becomes a `connect` to both sides (the endpoint of a
  peer is its UDP address if it is on uTP, else `ip:listen port`), or the BEP's error; 8 requests per
  initiating IP and minute, 64 tracked IPs, endpoints filtered like PEX addresses (public unless the
  session or the peer is local, IP filter). **Initiator:** a failed direct dial of an address that a
  connected peer advertised with the holepunch flag sends one rendezvous through that peer; at most 4
  pending per torrent, 10 s timeout, 60 s backoff per target. **Target/initiator on `connect`:**
  `Conn::Holepunch` opens `nt_utp::Socket::connect_holepunch` through the session's uTP driver
  (`UtpHandle::connect_holepunch`, which also claims a half-open incoming SYN from the same endpoint),
  then a plaintext handshake; at most 8 such dials per torrent and 2 per relay, subject to the usual
  cap, admission, ban, IP filter and one-connection-per-IP rules. The peer shows as
  `PeerSource::Holepunch` with `PeerFlags::holepunched`. `SessionConfig::nat_simulation` (hidden, tests)
  makes a session refuse incoming TCP and drop uTP datagrams from endpoints it has not sent to.
- **Queueing:** "active" is a scheduling class gating connections, announces and upload grants (each torrent's own choker, bounded by its upload limit); torrents
  slower than 2 KiB/s don't count; re-evaluated on scheduling changes or after 30 s. Paused torrents hold no peers or buffers.
  The session queue wakes after relevant actor stats are published or a registration closes. It also
  wakes at policy, seed goal, persistence and control retry deadlines and checks at least once a second
  while an inbound connection waits for a grant. Torrent actors account for applied transitions into
  and out of unheld seeding (including partial and forced seeds). Ranking, time goals, and live
  seeding time use the same monotonic clock, which credits at most five seconds per observation gap.
  Ranking checkpoints save whole seconds in `queue.state`. Time goals and live seeding time
  use the lifetime baseline from the torrent's resume record.
  The tracker driver keeps the latest valid pair of seeder and leecher counts per configured
  URL and swarm (up to 32 URLs and two swarm identities per registration). It publishes
  count and timestamp snapshots through a per-registration watch. The queue reads them only
  during evaluation. It takes the maximum of each count independently across trackers and
  hybrid swarms, using samples less than 75 minutes old on the uncapped monotonic clock.
  Both counts must be present in a successful announce or scrape. Partial and failed
  replies leave the previous sample and its timestamp intact. Holding a torrent suspends
  both announces and batched scrape enrollment. Held torrents retain samples until expiry.
  Removed endpoints, retired registrations, retired networks and previous private tracker
  selections lose their samples. Tracker publications never wake the queue or add requests.
  Within each protection class (protected, ranked, recently stopped), the baseline order is
  share ratio, seeding time, incumbent preference, then FIFO. Seeds with fresh counts compete
  for positions occupied by known candidates, in ascending order of
  `seeders / max(1, leechers)` with baseline tie-breaking. Unknown seeds keep their baseline
  positions. An observed zero is a valid count. The existing 120-second default protection
  applies to newly started and recently displaced seeds.

### nt-api and UI events

`nt-api` defines the serde data contract (`API_VERSION = 1`) for the engine thread and its clients.
`nt-engine` maps this runtime-independent contract to `nt-session` on its own runtime.

`Command::AddSeed` adds existing complete payload in seed-only mode;
`Command::SetSeedOnly` converts a paused file entry without releasing its library
claim or losing history. `StoredSource::Seed` persists the mode in library schema 2,
which upgrades schema 1 and gates older binaries. Both the engine's library claims
and the session's live reservations allow reader/reader overlap and reject overlap
with a writer, including physical aliases. The concrete bound storage rejects
writes and relocation, verifies existing lengths instead of allocating files, and
preserves read-only access across rechecks and rebinds. Seed-only startup reuses
metadata-validated checkpoint pieces, including physical `.part` files that it
never publishes. Changed files and explicit rechecks still hash payload data.
Incomplete seed-only data fails before transfers.
Seed-only entries cannot move, change file selection, or delete payload; their
`TorrentRow::seed_only` flag is included in snapshot diffs. The wire metadata and
the identity of each swarm remain independent. Native uploads expose `seedOnly`;
Transmission RPC exposes `nt-seed-only` and capability `nt-seed-only-supported`.

`nt_api::read` supplies serde `ReadMode` and sanitized `ReadError` without a runtime or binary
buffer dependency. The fixed-size `OpenReader` query resolves the entry and takes admission.
`VerifiedReader` lives in `nt-engine` and awaits the torrent actor outside the engine inbox.
The returned `Bytes` is an in-process payload. The serialized command and snapshot formats
remain at API version 1. Playback resume uses the existing persistent engine command path,
including publishing the normal state and alerts. It honors the queue and entry lifecycle.
Before restoring persistent state, `Engine::start` resolves the state directory and takes
an exclusive OS lock on `<state_dir>/.lock` with `File::try_lock`. The engine persists to
that same canonical directory, exposed by `Engine::state_dir`. The lock must be a regular
file with one link, and torrent exports reject equivalent destinations. Contention returns
`StartError::StateDirInUse` with the directory and, when readable, the recorded PID.
The runtime owner thread retains the open file through runtime teardown so pending state writes
finish before a successor can start. `Engine::shutdown` waits for the lock to be released.
After a process exit, the OS releases the lock and the file can be reused. Cross-host
exclusion requires the filesystem mount and server to propagate OS locks.
At startup it maps `EngineSettings::tcp_recv_lowat` (default `true`) to the session's TCP
receive threshold setting on Linux and Android.
`Engine::fetch_metainfo` takes `nt_api::command::MetainfoUrl` and returns `FetchedMetainfo`
for a later `Command::AddTorrent` or `Command::AddMagnet`. The actor answers a query with
an `Arc` to the current network generation's lazy `MetainfoFetcher`. The HTTP work runs
separately on the engine runtime, and a blocking worker validates torrent bytes. A retired
generation cancels its fetches. The fetcher reuses the web seed transport and its address
and redirect policies, honors the selected binding, and uses the configured proxy when
either tracker or web seed proxying is enabled. The fetcher allows local destinations when
`EngineSettings::metainfo_url_allow_local` is set or the underlying session is local-only.
Each generation has a 64 MiB in-flight HTTP budget, a 32 MiB body cap, a 30-second HTTP
deadline and at most five redirects per fetch. `CommandErrorCode::Network` covers
blocked, timed-out and failed HTTP exchanges.

`Command::AddTorrent::root_name` optionally maps a multi-file torrent to an existing
local root directory. The engine validates the portable component and applies it to
`Metainfo::storage_root_name()` before binding storage or claiming output paths.
Rows, file lists, moves, and deletion use the local root; wire metadata, info hashes,
exports, and web-seed paths retain the original name. The library entry and pending
deletion journal persist the mapping. Library state version 4 reads versions 1–3
and upgrades them on save; older binaries reject version 4. The serialized API stays at
version 1 because the command field is optional. Transmission RPC exposes the option
as `nt-root-name` and advertises `nt-root-name-supported` in `session-get`.

`Command::AddTorrent::path_mappings` adds file and nested-directory mappings below
that root. The metainfo layer validates the complete effective layout atomically;
longest-prefix matching uses original paths, so rules do not chain. Local path
accessors supply storage, ownership claims, file tables, moves, and removal.
`FileEntry::path` and wire metadata retain the original paths for exports,
web seeds, and protocol geometry. Library entries and pending deletion records
persist the mapping rules and revalidate them before reuse. RPC exposes
`nt-path-mappings` and the `nt-path-mappings-supported` capability.
Mapping validation runs with metainfo parsing on the blocking worker, before
content checks classify the effective local filenames.

Bound payload storage reserves both each logical filename and its appended `.part`
variant. It adopts an existing variant without changing metadata and refuses
ambiguous pairs. New payloads use `.part`. Matching resume checkpoints retain
verified pieces in partial files without rereading them. Publication requires a
hash proof for every covering piece, either from this run or from a checkpoint
validated against the bound files. The disk worker syncs and publishes the normal
name with a no-overwrite rename. Read-only storage never publishes.
Deletion journals record the physical variant so restart recovery cannot select a
different file merely because its name exists.

The underlying `nt-session` torrent stats publish about once a second for active torrents.
The session reports verification phase separately from operational pause and queue
state. The engine carries that phase into `TorrentRow::verification` and snapshot
diffs. RPC and native clients use it to distinguish queued checks from active
checks, including checks requested while paused. Presentation does not change
pause intent or transfer admission.
Settled, peerless torrents publish on change and at least every 10 s. Rates use the elapsed
time between samples, and active and seeding times advance with the published snapshots.
The torrent actor tracks dead entries in its address book and computes `TorrentStats::known_peers`
in O(1) from the map length minus that count. `Engine::detail_summary` exposes the result as
`StatsDetail::known_peers`, separately from the dial queue length (`candidates`). `nt-ops::get_detail`
passes the summary to both the Tauri and HTTP adapters. The live peer table comes from the
separate `nt_api::snapshot::TorrentDetail` contract.
`TorrentRow` also exposes the active web-seed task count (`webseeds_sending`, zero outside
downloading), sampled payload activity (`activity_date`, not persisted), and checking
progress (`pieces_checked` / `pieces_check_total`). Check progress counts settled decisions,
including failed, trusted, and skipped pieces, and excludes in-flight checks. Payload
activity follows increases in separate run-scoped upload/download counters; resets alone
do not change it. Older rows deserialize these counters as zero and the date as absent.
The engine retains a `TorrentHandle::observe()` cursor per running entry and caches
rows across publications. Stats, metainfo and tracker issues have independent cursors.
The engine caches `TorrentRow::content_size` in the entry when metadata becomes available.
The UI displays and sorts by this optional pad-free byte count, with `total_bytes` as a
fallback for older hosts. `total_bytes` measures the piece space, including padding.
The engine also caches the one-time `nt-metainfo` content check in the torrent entry.
It checks file and cached magnet metainfo on the loading worker, and newly acquired
magnet metainfo on first adoption. `nt-api` owns independent serde types.
`TorrentRow::content_risk` propagates through snapshot diffs, and
`TorrentDetail::content_warning` carries the whole-torrent count and reasons plus up
to 20 samples with bounded display paths. `FileSnapshot::flag` marks those sampled indices. The fixed-size
`Alert::SuspiciousContent` is queued once for a warning on a torrent added in the
current run. Warnings are recomputed from metainfo on restore, without an alert.
Queue fields are checked independently for each row using
`TorrentHandle::queue_position_and_management()` or the saved settings of a stopped
torrent. Each one-second tick samples session gauges after alert generation and publishes
a new snapshot only when a row, a session field or engine status changes. This includes
visible ETA and lifetime-second changes. An idle tick retains the current `Arc<Snapshot>`.
Command effects on the publication are visible before the reply. Identical or failed
commands advance the version only if the sampled publication changes.
How to embed the engine in another UI, with a runnable example: [`ENGINE_API.md`](ENGINE_API.md).
With the `nt-engine/test-util` feature, integration tests can hold a matching label save,
removal publication or journal clear on its blocking worker and inspect the last publication
and occupied command mailbox slots.

Proxy settings stay out of the engine API: `ntops::proxy` defines the client projection `ProxyView` (the password
is reduced to `password_set`), the partial `ProxyUpdate` and the pure `apply_proxy_update` merge with its validation.
Each host owns its stored proxy and applies updates inside its serialized settings writer: the desktop in
`SettingsStore`, `ntd` in the `ntd.json` writer. A proxy change takes effect when the engine restarts.
Desktop IPC never carries the stored password (`get_settings` sends `ProxyView`).

The desktop and daemon settings stores also own label definitions. At add time, the shared
`ntops` resolver normalizes the torrent labels and selects the final folder from the explicit
path, the first label with a folder in torrent-label order, or the host's default download
folder. Remote adapters authorize the final and incomplete paths separately and pass both
scopes to the engine. A label definition becomes active after the settings writer saves it.
The engine receives the chosen paths and initial labels through its existing add commands.
Subsequent definition edits and torrent relabeling leave the stored destination in place.

The desktop and daemon own alternative bandwidth policy in their existing serialized settings
writers. `ntops::speed` evaluates the weekly window and the temporary manual override and
selects one effective pair in B/s. At start each host computes the effective pair (`SpeedState::at_startup`) and passes it as
`EngineSettings::initial_global_limits`; its scheduler begins with that pair already applied.
Each writer sends `SetLimits(Global)` when the effective pair
changes and remembers the pair after the engine confirms it. The timer only requests
re-evaluation at minute boundaries through a coalescing `watch`. Automatic switches update
runtime state without writing settings. Each host stops its scheduler before draining or
replacing the engine. A separate `watch<SpeedStatus>` feeds the Tauri tray and `speed-mode`
event, and the same-named SSE event on both web hosts. Its delivery is independent of
engine snapshot versions.

The desktop app calls `ntops` for shared UI operations. Its typed arguments follow the
desktop IPC field names, and its replies serialize to the existing UI data shapes. The
desktop adapter owns native file paths, application settings and Tauri event delivery.
Desktop pushes poll about once a second and carry the engine generation, as do pulls.
The UI compares it before the snapshot version because each engine starts its own counter.
For a magnet awaiting initial selection, `Engine::held_magnet_metainfo` checks the hold
and shares the verified `Arc<Metainfo>`, or reports that metadata is pending. The app acquires
preview admission before requesting the snapshot and projects pages on a blocking worker
without a progress sample or storage binding. The same projector bounds local and uploaded
previews before copying row paths. File indices stay in metainfo order across pages and the
engine checks the hold again on confirmation.
The desktop add-bytes adapter returns the assigned ID. Desktop and HTTP add replies
preserve the engine errors' code and existing torrent ID across `ntops`.

The shared Add Links sheet uses a sheet-scoped controller with the same commands as the
single-link flow. It groups identical input and verified info hashes, previews downloaded
metainfo before submission, and matches typed duplicate IDs against the current batch.
It allows two URL fetches and reserves 32 MiB for each until it receives a file. Retained
metainfo and in-flight reservations share a 64 MiB limit. Preview and add operations run
one at a time. When the byte budget fills, adding or removing reviewed entries releases
capacity and queued reviews resume. The first add captures the destination, labels, pause
preference and magnet auto-confirm setting for subsequent groups and retries. Every magnet,
including an HTTP redirect, uses the host's persistent file-selection hold. The default
URL selection uses the hash-bound Danger rule from the multi-file add sheet. Closing aborts
reads and waits for an outstanding mutation, preserving its result in the library.

Desktop and SSE read snapshot and status from one publication via `Engine::snapshot_with_status()`.
They process alerts independently of the version. SSE sends a keepalive every 15 seconds
during snapshot silence.

- `Command` accepts metainfo bytes or a path, magnet URIs, lifecycle commands, file priorities and
  upload/download limits at session, torrent or peer scope. Limits replace both directions.
  A missing limit leaves that scope uncapped, and a zero limit stops transfer in that direction.
  `EngineSettings::initial_global_limits` uses the same `Limits` type in bytes per second
  and defaults to unlimited. It initializes the session's bandwidth hub before torrent
  restore. Later changes use `SetLimits` at global scope. `ntd` loads its saved limits before
  startup and reapplies live settings under the state directory lock to pick up any edits
  saved by a daemon that was exiting during the first read.
  `CommandResult` carries the command outcome or a typed error. Adds return their assigned
  ID after durably saving the library. A duplicate info hash returns `CommandErrorCode::Duplicate` with the existing torrent's
  ID in `CommandError::existing_id`. An overlapping output path or filesystem alias returns
  `InvalidState`, or `Busy` while a removal still holds the output.
  `AddTorrent` and `AddMagnet` accept an optional `preallocation` field with values `"sparse"`,
  `"full"` or `"none"`. Omitted or null values use the session default. The engine saves the
  override with the torrent entry and reuses it on resume and restart. An add with `paused: true`
  prepares payloads when the torrent first starts.
  An optional `incomplete_path` binds initial storage there and captures the final
  `save_path` and volume in a per-torrent `completion` record. `Engine::command_with_save_scopes`
  requires both canonical scopes for a scoped add that supplies both paths.
  Adds from a `.torrent` probe both folders on a blocking worker and use the final folder
  directly if it alone contains payload. Magnets initially bind to the incomplete folder.
  Both adds accept sparse `file_priorities` pairs of zero-based metainfo indices and
  `FilePriority` values. Omission uses the default selection. Explicit entries override
  magnet `so=` at their indices and the last entry for an index wins. The library stores
  the list before the add returns, and the session stages the effective priorities before
  checking or writing payload. A later resume selection takes precedence on restart.
  Invalid indices return `InvalidInput` once metainfo is available. For an accepted magnet
  whose file list arrives later, the same code is reported in `Alert::TorrentError`.
- A magnet added with `select_files_before_download` keeps its payload on hold while
  discovery and metadata exchange run. Verified metadata and the complete file table become
  available without a bound payload layout. The session stops discovery once the file list is
  ready. The stored library and `TorrentRow::awaiting_file_selection` keep the hold discoverable
  after restart. `ConfirmFileSelection` reserves known output paths before saving the
  chosen sparse priorities and start mode. The torrent actor binds storage and installs
  those priorities after the save, before checking or requesting any piece. If directory
  sync and both rollback renames fail, the engine applies the published selection, retains
  its claim, returns `Io`, and retries the save. A
  confirmation before metadata claims its outputs during adoption. Recovery loads existing
  claims first and checks those unclaimed outputs again. The library retains edits to
  confirmed selections through shutdown, even before the initial check, and takes precedence
  over checkpoint priorities. `CancelFileSelection` removes only the pending library entry
  and its torrent state. `SetFilePriorities` validates sparse edits and applies them in one
  actor message and selection pass. Adds, confirmations and batch edits reserve their
  priority vector's allocated bytes against a shared 16 MiB engine budget before sending.
  The permit stays with the command through processing. Oversized vectors return
  `InvalidInput`, and temporary exhaustion returns `Busy`. A separate session-wide byte
  budget covers queued priority vectors until each torrent actor consumes its message.
  Hosts can opt in with `Engine::add_auto_confirm_magnet`, which saves an optional
  `auto_confirm` flag in the held library entry. The engine queues held magnets with
  verified metainfo when the policy is installed or when metainfo becomes available
  on a new or restored entry. It runs one evaluation at a time on a blocking worker. `ntops`
  supplies the selection policy using the same Danger findings as the preview. The
  engine applies the result through its existing confirmation path with the stored
  paused preference. When the policy leaves zero wanted files, the hold stays available
  for manual confirmation without retrying on each tick. A successful confirmation
  clears the flag in the same list save.
- The engine runs metainfo parsing and hash verification for adds on a blocking worker.
  Adds reserve the session registration before saving, and payload work starts after the save.
  The engine commits proposed library settings before applying them. A failure to publish or
  sync the list returns `Io`. The engine republishes its prior list after a failed sync
  and retries once if the rollback rename fails. If both rollback renames fail during an
  add, the published torrent and its claim stay in the library and the error reports that
  outcome.
  Storage moves check both source and destination claims before starting a paused torrent.
  They keep both output claims and pause payload I/O while saving the new path.
  When a copied payload has a different length from its metainfo, the engine saves the
  destination's identity and length in the torrent list after syncing the copy and before
  removing its source. Relocation publishes and removes one file at a time, so only copies
  with an off-length payload need this save. On restart, the engine reclaims both roots,
  retries the move with payload I/O paused, and verifies the recovered files at the destination.
  An existing copy with a recorded identity or length mismatch is a collision. A committed
  move or completed rollback clears the evidence. The optional record defaults to absent
  in older lists and uses the existing list version.
  File identities are device and inode on Linux and macOS, and volume serial and file index
  on Windows. The record assumes a stable identifier on the same mounted filesystem.
  FAT-family filesystems can change identifiers across lookups or remounts. Windows volumes
  identified as ReFS reject off-length copies because the filesystem needs a 128-bit file ID.
  When a saved identifier changes, recovery retains both claims and reports the collision.
  If the save fails, the session undoes the original relocation journal. If undo fails,
  the engine reports the failure and retains both claims. The library stores the other
  root with the torrent so a failed removal can retry both locations, including after restart.
  The torrent stays stopped in the error state until removed. If the destination list is published and both attempts to republish the prior list fail before rename, the session
  keeps the destination and the engine retries saving the list while reporting `Io`.
  A magnet without metadata defers binding its output until the save determines its path.
  A move can proceed before a paused magnet's deferred initial check. With a state directory,
  the move writes a durable invalidation before reporting success. If the invalidation
  fails, the engine returns `Io` and keeps the installed path in the library. The initial
  check uses the new storage and writes its first progress checkpoint when it runs.
  Library claims cover normalized output paths and detect filesystem aliases for paused entries
  and pending moves.
  Automatic completion moves start once the wanted selection is durable and the torrent is
  unpaused. They check the pinned destination volume again, then durably save
  `completion.started` before staging the move. Relocation checks available space on the
  actual destination filesystem before staging a cross-volume copy. The ordered commit
  publishes the new binding and clears the completion record together. `TorrentRow` updates
  `save_path` and clears `complete_path` in the same publication.
  After a crash, the engine claims both roots and defers the initial payload check until it has
  replayed the move to the destination. It reuses the off-length copy journal and can also
  record a file's stable identity before an off-length rename. Successful replay verifies
  the destination and restores the user's pause setting. An unavailable target keeps the
  check deferred and surfaces `move_error`. Ordinary rollback leaves the source usable and
  retries from the engine tick after 30 seconds, doubling to ten minutes, or on `Resume`.
  An inconsistent rollback retains both removal roots and enters the storage error state.
  Explicit moves clear the pending completion target on commit. Removals wait for an
  active move, and a persisted start marker makes the target eligible for deletion evidence.
  A magnet claims its paths after metadata verification and before the session binds
  payload storage. Removal replies after publishing the list and attempting the directory
  sync. It preserves payloads when legacy entries share outputs. Destructive cleanup
  waits for a durable list, and claims and kept metadata stay held until the cleanup
  journal clear is durable. During asynchronous add preparation and publication,
  removal publication, the journal clear and their periodic retries, the engine actor
  serves a separate 64-slot query inbox and samples
  snapshots and rate history. Heap-backed requests share the 16 MiB mailbox budget.
  Bounded detail and metainfo requests carry only fixed-size fields and
  reply handles, so they also run while the mailbox payload budget is full.
  When a transfer-time selection cannot fit, a fixed-size query samples the library
  clocks and the caller filters the results.
  Cached reads can see the old row during publication. File queries use offline data
  when available and return `Busy` if they need an actor held for payload removal.
  Detail and file queries that await a torrent actor run in at most 16 reply tasks;
  saturation returns `Busy` without delaying other queries. Each task retains its
  mailbox payload credit and engine-side context captured at admission. Caller
  cancellation or engine shutdown releases the task and credit.
  The actor applies each save result before taking mutations,
  move and removal completions or shutdown. It starts only one list write at a time
  and keeps any dirty state sampled after taking the save image. Loading and saving
  enforce the 64 MiB list limit and the 100,000-entry cap.
- Each `Snapshot` has one version for the session counters and all torrent, peer and file rows.
  Versions strictly increase within an engine generation. A status-only publication advances
  the version and produces a patch with only the base and target versions.
  The engine assigns stable torrent IDs and per-torrent connection IDs. File indices are zero-based
  within the torrent's metainfo. Snapshot keys and embedded torrent IDs must agree. IDs and versions
  are decimal strings on the wire to preserve their full 64-bit range in JavaScript. Serde paths use
  UTF-8. Rates are bytes per second, progress is in millionths, and ratios are in thousandths.
- Torrent rows expose `wanted_bytes` and `wanted_verified_bytes` alongside whole-torrent
  progress. A piece shared by wanted and skipped files counts at its full length. The torrent
  actor refreshes the byte totals when the selection or picker changes and updates them on
  piece verification. Snapshot sampling reads the cached counters. The queue sends a distinct
  pause command when a seeding goal is reached, and the engine persists the pause cause.
  Paused rows restore progress and selection from the last durable session checkpoint when
  available. A legacy list recovers a missing pause cause from `queue.state`. A path-only
  change for an offline magnet clears verification and the goal stop tied to the old root.
  The picker maintains missing wanted byte availability incrementally for BitTorrent peers.
  HTTP seeds still contribute to picking. Pause requests close the swarm and defer picker
  withdrawals to disconnect events, and the published count stays zero while they drain.
  `Engine::desired_available` reads the last count without sending a command to the torrent actor.
- `diff` walks the snapshots' ordered tables and emits only added rows, removed IDs and changed fields.
  On patches an omitted field retains its value and `null` clears a nullable field. `apply` requires the
  patch's exact base version and a strictly increasing target version. Version gaps are valid when
  diffing directly from the retained base. Request a fresh full snapshot when the base does not match.
- Torrent detail in v0.1 uses polling via `GetTorrentDetail { id, include }`. `DetailParts` selects
  peers, trackers, files, pieces and rate history independently and defaults each selection to false.
  `CommandOutcome::TorrentDetail` returns a point-in-time sample with empty vectors for unrequested
  tables. Every detail response includes `limits`, `seeding_goals` and `symlinks`, even with all
  tables disabled. Poll only for the open detail view to keep table sampling out of the session
  snapshot and diff stream. Limits and seeding goals are delivered only this way: the row snapshot
  stream does not carry them, so a client (the desktop app) polls the detail to refresh them.
  `Engine::detail_summary` provides metainfo facts and stats without building a file list.
  The legacy desktop and web `get_detail` command samples at most 2,000 file rows and
  sends the total file count with the reply.
  A magnet held for initial file selection applies the preview ceilings of 120 file rows and
  256 KiB of estimated JSON before copying root-prefixed paths. If either ceiling would
  truncate a requested file list, `GetTorrentDetail` returns `InvalidState` and directs the
  caller to `Engine::held_magnet_metainfo` for paging.
- The desktop and web Files tabs browse the verified `Arc<Metainfo>` shared by
  `Engine::metainfo`. The catalog is available for running, held and stopped torrents
  once metadata is known. A bounded blocking worker projects up to 100 children within
  256 KiB of estimated JSON. Folder rows aggregate descendant file counts and sizes.
  Folder priority edits resolve metainfo component prefixes on the worker and submit one
  `SetFilePriorities` batch under the existing 16 MiB mailbox limit.
- `Engine::file_status` charges index requests against the same mailbox byte budget
  and returns up to 1,000 `nt_api::FileStatus` rows in request order. The torrent actor
  measures verified coverage over the selected metainfo byte ranges. It reuses a lazily
  built v2 metainfo-to-layout index for priorities and clears it when the storage layout
  changes. Stopped rows use the detail view's zero-byte baseline and saved or add-time
  priorities. The poll reads the visible file indices without copying paths or accessing
  storage. Padding and symlinks are excluded from the browser and rejected by the sampler.
- A torrent actor builds its requested piece map from picker state in one sequential pass,
  with a sparse update for outstanding streaming requests. Its only output allocation is
  two bits per piece, capped by the 2,097,152-piece metainfo limit (512 KiB). JSON encodes
  the bytes as padded standard base64. `PieceMap` deserialization checks the expected
  encoded size before decoding, then requires exactly `ceil(piece_count / 4)` bytes and
  zero unused bits. A missing picker leaves the part absent.
- The engine actor records the published download and upload rates on its one-second tick
  in an entry-owned history and records their sum in the session history. The two bounded
  rings hold 300 one-second samples and 180 completed ten-second averages as `u32` KiB/s
  pairs (3,840 bytes per allocated history). The actor sums and averages in bytes per
  second before rounding down to KiB/s and saturating. Read replies convert the stored
  samples back to `u64` bytes per second. Histories allocate on the first nonzero traffic
  sample and a removed entry releases its rings before background cleanup. Reads copy
  history only in `GetTorrentDetail` with `rate_history` selected and in
  `GetSessionRateHistory`. Session history uses a read-only actor message that skips
  torrent sampling and snapshot publication.
  Piece maps and histories are independent of snapshot publication and diffs.
- `limits` reports the configured `SetLimits` torrent-scope upload and download caps in bytes per
  second. `null` means uncapped at this scope, and zero stops transfer in that direction. Session
  caps still apply. `SetLimits` sets only rates. The engine saves torrent caps in `torrents.json`
  and reapplies them when the torrent starts.
- `symlinks` reports BEP 47 results from the latest torrent stats. `created` and `errors` count
  events during the torrent actor's run. Errors include creation, removal and ownership record
  failures. `skipped` counts links left alone by the most recent creation pass because they were
  already present, neutralised or unsupported. Counts can update after payload completion, when
  the disk pool finishes link creation. They start at zero for each run.
- `PeerSnapshot` reports connection flags, source, transport, encryption, rates in bytes per second
  and known availability in millionths. Producers bound and sanitize the client display label.
  Older peer flags deserialize the added fields as false.
  The endgame flag identifies peers with unanswered requests while the picker is in endgame.
  `TorrentRow::seeds` counts connected peers that have every piece, including skipped pieces.
  `TorrentRow::peers_sending` and `peers_receiving` count connected peers with a nonzero per-peer
  payload download or upload rate (peers we receive from, peers we send to).
  `TrackerSnapshot` reports tier, status, the last error and any known swarm counts. Announce times
  are relative to the sample, with seconds until the next scheduled announce and seconds elapsed
  since the most recent attempt started. `FileSnapshot` reports the original `FileIndex`, relative
  display path, size, verified bytes, progress and priority.
- The session samples detail on the torrent actor (`TorrentHandle::detail`): at most 500 peers (fastest
  first, total reported), per-peer rates from relaxed byte counters in the peer tasks smoothed on the 1 s
  tick, trackers from the tracker driver's scheduler view plus the outcome of the last announces, and
  files from the have-bitfield. Tracker seeders and leechers come from announce answers. Completed
  downloads come from the latest successful scrape. The table follows the configured tier order.
  A torrent without a running handle shows its file list and its effective tracker tiers.
- `SetFilePriorities { id, files }` carries a batch of `(FileIndex, FilePriority)` pairs and uses the
  existing `Accepted` outcome. The single-file `SetFilePriority` wire format remains supported.
  Both commands return `Busy` during a storage move, so the engine actor can settle the move.
  `Engine::edit_file_selection` accepts ordered lists of wanted or priority edits and resolves
  them in the torrent actor against the latest queued or applied selection. It shares the
  batch mailbox budget. It applies the valid indices from the first invalid list before
  reporting the error. The native batch command validates every index before making a change.
- `Engine::file_table` samples explicit metainfo entries, including v1 padding. The sampler
  checks the row and path budgets before allocating the table. Paths and progress are opt-in.
  Progress intersects each file's byte range with verified pieces and held blocks. An offline
  entry uses its matching durable resume bitfields. Count-only queries allocate no file rows.
- `QueueMove { id, to }` moves a torrent up, down, to the top or to the bottom of the queue.
  `SetAutoManaged` controls whether the session queue manages the torrent. The torrent row reports
  `auto_managed` and a zero-based `queue_position`, which is absent outside the queue or when
  auto-management is off. `SetSequential` controls the row's `sequential` flag. The engine
  saves an explicit setting in the library and reapplies it to the session when the torrent
  starts, overriding an older checkpoint. The engine learns the flag from the session when
  there is no explicit setting. Older torrent
  snapshots default both flags to false and accept an absent queue position.
- `TorrentRow` also carries identity, all-time totals and times: `info_hash` (the 20-byte wire id as
  40 lowercase hex digits), `total_uploaded` / `total_downloaded` (payload bytes over the torrent's
  whole life, from the resume record plus the current run; `uploaded` / `downloaded` stay run-scoped),
  `active_secs` / `seeding_secs` (whole lifetime seconds from completed transfer intervals)
  and the optional Unix-second timestamps `added_at` / `completed_at`. Each torrent actor
  accounts for downloading on the monotonic clock and seeding on the queue's capped clock.
  Both stop during verification, pauses and queue holds. `TorrentStats` carries the settled
  durations. `Engine::transfer_seconds` samples clocks at a common monotonic instant
  and returns readings for the requested IDs without publishing a snapshot.
  RPC `secondsSeeding` and time goals use
  the same lifetime total. For integration tests, the `test-util` feature exposes
  `Engine::start_with_test_clock` to drive the engine on a current-thread Tokio runtime.
  A clean shutdown checkpoints
  elapsed transfer time even for a torrent without traffic. The engine remembers the last
  seen totals and times in `torrents.json` (`StoredTorrent::totals`) for offline torrents.
  The list's one-time migration credits completed legacy goal stops at the old exact
  minute boundary with the first second beyond it and updates the matching resume record.
  All row fields introduced for lifetime totals default when absent in JSON.
- Labels: `AddTorrent` / `AddMagnet` take `labels: Vec<String>` (default empty, omitted from JSON
  when empty) and `SetLabels { id, labels }` replaces a torrent's set; `TorrentRow::labels` reports
  them and `StoredTorrent` keeps them. `nt_api::labels::normalize_labels` is the single validator:
  at most 32 labels of 1-128 bytes, no control characters and no `,`, otherwise `InvalidInput`;
  case-insensitive duplicates are dropped, first spelling and order kept.
- Remote adds and moves use `Engine::command_with_save_scope`. The host supplies the authorized
  canonical destination and allowed root in a `SavePathScope`. The stored torrent keeps that
  scope with its display path. Disk workers verify the scope when binding storage and deleting
  payload, including after a paused add, magnet metadata adoption, or restart.
- Shared clients use `Engine::update_torrent_settings` to compute partial rate and seeding edits
  against current engine state in a single actor turn. The Transmission adapter reads torrent
  rate caps, effective seeding goals and the shared peer ceiling with `Engine::torrent_settings`.
  It sends one request for the selected IDs, and the engine walks its library once. ID lists
  are charged against the same 16 MiB mailbox payload budget as file priority vectors and
  ordered file selection edits.
- `Engine::session_network_status` reads the session's effective peer connection ceilings,
  active IP filter range count and running network services on the engine actor. It leaves the
  snapshot version unchanged. The Transmission adapter combines this with the store-buffer
  budget in `SessionMemoryStats` and its own live settings.
- `SetSeedingGoals { id, goals }` replaces a torrent's seeding thresholds. `SeedingGoals` uses
  `ratio_milli` (uploaded / max(downloaded, verified) in thousandths) and `seed_time_secs`.
  An absent threshold disables that goal unless `inherit_ratio` or `inherit_time` is set for it.
  Each inherited threshold follows subsequent session updates. A time goal pauses the torrent
  once the whole seconds spent seeding strictly exceed the threshold. `SetSeedingGoals` works on a paused or queued
  torrent too: the override is stored and applied when the torrent starts. `ClearSeedingGoals { id }` removes the override
  and follows subsequent changes to the session defaults. The engine persists both commands in
  `torrents.json` and reconciles them with `queue.state` when the torrent starts. A paused torrent
  can clear its override without starting. `SetSessionSettings { settings }` updates
  `active_downloads`, `active_seeds`, `active_checking`, `active_limit` (total active slots) and
  default `seeding_goals` for inherited thresholds. Omitted settings keep their current
  values. The engine persists an explicit session goals update in `torrents.json`. Persisted
  session goals override the `EngineConfig` defaults at the next startup: the user's last choice
  wins, and the config values apply only until the first `SetSessionSettings` with goals. A zero queue
  limit disables the corresponding slots for auto-managed torrents.
- `ReplaceTrackers { id, tiers, if_current }` returns `Accepted` after saving the configured
  tiers in `torrents.json` and applying them through the torrent actor. The override is also
  supplied with the initial registration after a restart or network outage. An empty list clears
  the trackers. New endpoints use the current network generation's tracker transport.
  Paused files and unresolved magnets support the same command. An optional `if_current`
  carries the opaque `tracker_revision` from the detail summary and guards read-modify-write
  edits against concurrent changes. Revisions are scoped to one engine run and serialize as
  decimal strings. The engine validates and charges edits against its shared 16 MiB mailbox
  payload budget before enqueueing. Magnet and torrent exports use the effective tracker list.
  The scheduler keeps each retained endpoint's source index, announce and scrape state per
  swarm. The tracker driver cancels removed regular announce jobs and settles their scheduler
  slots before the edit replies. Shared UDP exchanges wait for the UDP actor to release any
  pending mux send. An HTTP request handed off for transmission or a UDP announce already
  admitted to the mux can still reach the tracker. Known registrations have a bounded
  window for a best-effort `stopped` announce. For private torrents the actor retires the
  previous tracker turn when the active endpoint is removed. The source index's lifetime,
  private turn generation and network cancellation token
  reject stale peer batches while allowing queued replies from retained endpoints.
- `SetSessionSettings` also accepts `announce_to_all_tiers` and `announce_to_all_trackers`.
  The session retains the live policy across network generations. The current tracker driver
  replans public swarms while preserving in-flight requests, tracker sessions, minimum intervals
  and retry backoff. Omitted
  values keep their current setting. `EngineSettings` supplies the startup defaults
  (`true` and `false`, respectively). The desktop and daemon settings stores persist edits.
- `SeedingGoalsView` reports effective `ratio_milli`, `seed_time_secs` and `action_on_reach` with
  `source` set to `inherited` for session defaults, `custom` for a full override, or
  `ratio_inherited` / `time_inherited` when only the named threshold follows the session.
  A custom goal with both thresholds disabled still has source `custom`. For overrides stored only in a legacy
  `queue.state`, readback maps the stored disabled time sentinel of `u64::MAX` seconds to `null`.
  Older detail responses deserialize with
  uncapped limits, inherited goals with disabled thresholds, and zero symlink counts.
- `SetStreamingRange { id, file, range, playback_bytes_per_sec }` replaces the torrent's streaming
  request. `range` contains a byte `offset` and `len` relative to `file`. `ClearStreaming` clears the
  request. `MoveStorage { id, save_path }` keeps its existing shape and `TorrentState::Moving`
  represents a move in progress.
- These controls use the existing `Accepted` outcome. The API version stays at 1.
- The engine actor owns a FIFO of fixed-size alerts. `EngineConfig.settings.alert_capacity` defaults
  to 2,000 entries and is clamped to 1..=100,000 (zero means one). On overflow the oldest alert is
  evicted in O(1). Each discard increments the cumulative, saturating `SessionSnapshot.alerts_dropped` counter
  for this engine run. Consuming alerts leaves the counter intact. Alert production never waits for a
  consumer.
- `nt_engine::NetworkInterface::is_supported()` reports the engine host's support for strict
  device pinning. Desktop IPC and the native web settings API expose it as the read-only
  `network_interface_supported` field. Both transports use `nt_engine::network_interfaces()`
  on a blocking worker to list host interface names and IP addresses for the settings picker.
  The desktop settings store calls `NetworkInterface::validate_address()` for a new exact
  address before saving. The check applies to the IP literal and works while the device is offline.
- `SessionSnapshot.network_interface_unavailable` is part of session patches and is also
  exposed by `EngineStatus`. `EngineStatus.network_binding` identifies the running engine's
  restriction and its representative source IP when active. The actor publishes it alongside
  availability so pending settings can be displayed independently of the active binding.
  `Alert::NetworkInterfaceUnavailable` signals a binding outage, including at startup.
- The desktop app will consume alerts via `Engine::pop_alert()` or `Engine::drain_alerts(max)`.
  Both remove alerts from the same queue in the order the engine actor enqueued them. The batch
  operation takes up to `max` alerts in one actor turn. The order reflects engine observation, and
  periodic sampling can coalesce intermediate states between observations.
- `TorrentRow::tracker_issues` lists current tracker rejections that require user action.
  The session's tracker driver keeps the latest actionable reasons for each tracker, swarm
  and request type. A later success or a different failure replaces the previous outcome
  for that request type. Each issue contains the tracker origin, a normalized reason and an
  opaque key for the configured tracker URL and rejection text within the engine run. The
  desktop shows a toast when a key first appears for a torrent or reappears after clearing.
  Snapshots without the field deserialize with an empty list, and torrent patches carry
  additions, replacements and clears. This status is independent of the torrent's transfer state.
- The first published row for an added or restored torrent emits `TorrentStateChanged` with its
  initial state. Further changes to the published state emit the same alert, including entering and
  leaving `Moving`. Move outcomes are returned by the command, and failures reported by the detached
  move also emit `TorrentError`. Removal emits `TorrentRemoved` when the entry leaves the engine.
  `Remove { id, delete_files }` saves the updated list before removing the entry from the
  snapshot and replying `Accepted`. For a payload deletion, the same save records the save
  roots and references the kept metainfo, or a private info dictionary for a resolved magnet.
  Before publication, the disk pool binds each root without creating it and records the
  root identity and each listed output's observed kind, identity, byte length and birth time
  or filesystem generation when available. It records genuinely missing leaves explicitly.
  The live torrent suspends new payload and link work and drains accepted jobs before capture.
  Its bound root and reservations constrain capture. If capture or publication fails, the
  session restores the torrent's prior running or paused state.
  The engine holds the output claim while a background task checks ownership, waits for the
  drain and captures evidence. Other torrents' commands can proceed, and commands requiring
  the torrent under preparation return `Busy`. Shutdown cancels unpublished preparations and
  releases the session holds before stopping those torrents.
  The kept metainfo's directory is synced before publishing the pending record.
  If the save fails before publication, the entry stays and the command returns `Io`. After
  publication a directory sync failure still returns `Accepted`, and the detached task waits
  for a durable save before link removal, shutdown with the final checkpoint and flush, and
  file cleanup. Startup syncs the list directory before the first replay touches payload.
  The engine pins the save roots when claiming or moving output. Startup reserves all pending
  roots before accepting commands, then narrows each reservation to the metainfo's outputs
  during background replay. The claim stores the normalized root separately from its file
  paths. A restored magnet can confirm its existing exact claim while a root is reserved.
  Known-layout admission, live removal and recovery also compare fresh filesystem identities
  against the other library claims, including paused torrents. Read-only, handle-relative probes
  detect existing aliases and overlapping destinations below aliased directories, even if the
  child is missing. A move checks source exclusivity, including possible roots of restored
  magnets without cached metadata, and applies admission rules to the destination on the same
  claim-table revision before starting a paused torrent. Claims use the recorded root and scope
  and keep filesystem observations transient. A missing volume retains its lexical claims.
  Probes use search-only handles on Linux and macOS where supported. Admission and move checks
  retain reachable ancestors and lexical claims when permissions prevent probing a Unix subtree.
  On Linux FAT/exFAT volumes, or for files with unstable inodes on macOS FAT/exFAT volumes,
  probes use the verified parent and on-disk name. If the name cannot be verified, only existing
  regular files in that parent are potential aliases. A probe lazily caches successful
  filesystem-type classification on each retained parent handle; failures retry on the next
  eligible leaf. Leaf identities and names are still read afresh, and the cache ends with the
  handle or comparison. Probes run on the disk maintenance pool
  outside the claim mutex. The claim-table revision must still match when the decision is
  published. A live removal with a shared or potentially shared output removes the library
  entry and keeps the payload without recording a pending deletion. After an interrupted move,
  the engine keeps the entry and both claims if it cannot establish exclusive ownership of both
  locations. If required evidence is unreadable, the removal returns `Io` and leaves the
  entry available to retry.
  Replay retains the record and reservation when a claim overlaps or inspection fails.
  Live deletion and replay use handle-relative operations on the disk pool, prune empty
  parents with matching directory identities, and sync affected payload directories before
  allowing the list to clear the record. Maintenance jobs charge their captured allocations
  to the disk queue's byte budget.
  The session supplies a directory ownership snapshot. For a complete multi-file seed, the
  engine also records the identities of existing directories containing listed payloads.
  An unavailable or changed root keeps that root pending. Recovery requires a matching birth
  time or filesystem generation for each root and each remaining entry. A changed leaf or
  one without sufficient identity evidence is preserved, and other verified files can
  still be cleaned up. A leaf already gone under a matching root
  is safe to retry and its surviving ancestors are synced. Cleanup failures emit
  `TorrentError` and retain the record, metadata and claim for the next start.
  The engine saves the cleared journal after processing a bounded batch of cleanup completions.
  If the save fails, it keeps the metadata and claims until a retry durably clears the journal.
  The list version stays readable and writes pending work under `pending_deletes_v2`.
  Legacy records without identity evidence are retained and alert without running deletion.
  A legacy record or a permanent mismatch can keep a conflicting add `Busy` until the
  pending record is manually resolved. Downgrading with pending work is unsupported because
  an older writer can discard the new field.
  A new add returns `Busy`
  if its info hash or output paths overlap a pending deletion. A magnet add also returns `Busy` in a
  save directory with a pending delete-with-files removal. A root reservation that blocks
  an otherwise exclusive removal with data returns `Busy` and leaves the entry in the library.
  `Engine::shutdown` waits up to 30 s for pending removals, which can continue in the
  background until the engine is
  dropped. A `Remove` during a move waits for the move before saving the list.
  `TorrentFinished` signals that the wanted data is verified and flushed, including when an initial
  check finds the data complete. Observed torrent failures emit `TorrentError`, and failure to
  persist the session's torrent list emits `SessionError` once until a save succeeds. Snapshots and
  command results carry the current state and any available error details.

### Desktop playback adapter

The desktop owns a separate Hyper HTTP/1 listener on `127.0.0.1:0`. It starts with
the first Play and closes when the token registry is empty. The registry admits four
streams, one per torrent, and uses 256-bit random tokens tied to the engine generation,
torrent ID, full metainfo hash, file index, length and media type. A token expires after
60 seconds before its first valid request, five idle minutes afterward, or 24 hours
total. The listener accepts up to 16 concurrent connections, with 16 KiB and ten seconds
for the request head and 15 seconds for a stalled socket write. It requires the exact
loopback Host and, for absolute-form requests, matching URI authority. The endpoint
serves GET and HEAD with single byte ranges for GET. Bad tokens return the same empty
404. Only the native launcher receives the URL.

A bounded FIFO per active torrent orders the GET token and user-pause checks,
`open_reader` and `seek_range` with desktop user Pause and removal commands.
The newest ordered open or seek owns the engine's playback window. A Pause from IPC or
Remote Access revokes the token and cancels GETs before sending the engine command.
An earlier open or seek therefore has an older engine order even if the engine defers
that seek's resume until the first pull. Successful removals revoke on commit, and
the snapshot publisher also reconciles removed torrents. Engine replacement and
app shutdown revoke tokens and drain the playback listener before stopping the engine.

HEAD returns media metadata without a reader. Each admitted GET opens a
`VerifiedReader` in Playback mode and waits for a verified first chunk before sending
the response headers. A first-byte timeout at 25 seconds returns `503` and
`Retry-After: 2`. A subsequent read error or a 30-second stall waiting for verified
data aborts the response body. The engine's verified have-set defines which bytes
can be served. The desktop IPC surface and state events are documented in the
[desktop design](../apps/nertorrent-desktop/DESIGN.md#desktop-playback-ipc).

### Session memory accounting

`Session::memory_stats()` samples live gauges from the buffer owners. The engine includes
them in `SessionSnapshot.memory` and supplies the alert queue gauges when it builds a snapshot.
Omitted memory fields deserialize as zero. Snapshot diffs carry memory changes and
`API_VERSION` stays at 1.

| Gauge | Bytes counted |
|---|---|
| Store reservation and limit | StoreBuffer semaphore capacity minus available permits, and the capacity itself. Reserved bytes include grants to waiting tasks. |
| Piece and spill buffers | Payload received into partial pieces and complete pieces retained for verification. A combined-job buffer stays charged through the write or through digesting if the hash fails. Spill bytes cover pending write-through runs, allocated verification ranges and active spill block fingerprints, including fingerprints parked during FD backoff. |
| Hash jobs | Logical inputs in actor retries, worker queues and running verification, including the hash stage of combined disk jobs. Shared padding and payload references count at their logical size, so this overlaps the piece and spill gauges. v2 per-block leaf hashing is not charged (its payload is the piece buffer); the fold, read-back piece checks, layers and metadata are. Buffered smart-ban digest jobs charge their payload once per piece. |
| Peer reads and writes | Visible `BytesMut` read capacity per established connection (sampled at emit, flush and read-reserve points) and framed bytes retained in pending writes until the transport accepts the batch. Both are published only when they move by 4 KiB or reach 0, so they can lag slightly but drain exactly. |
| DHT tables | Estimate: 64 bytes per good or questionable routing node, summed across address families. |
| Alert and PEX queues | Alert length and length × `size_of::<Alert>()` (valid only while `Alert` owns no heap data; asserted at compile time). PEX counts encoded outbound messages and inbound decoded address vector capacity while delivery is pending. |
| Upload read cache | Cached payload length from the shared file pool's existing LRU accounting. |
| UDP receive slabs | Active and parked slabs at 128 KiB each, summed across running muxes. |

Owners update their gauges at queue or buffer boundaries in O(1). The session counters live in
one struct with each atomic on its own 64-byte cache line; charges hold a single `Arc` to it plus a
gauge selector. Relaxed atomic gauges are read independently, and the cache sample reads the live total under its existing lock.
The gauges overlap where a reservation or another task covers the same payload. Allocator
overhead, kernel socket buffers, OS page cache and backing allocations pinned by split
`Bytes` fall outside these gauges. DHT tables, UDP slabs and engine alerts can remain live
after a torrent shuts down. DHT peer and BEP 44 item-store bytes need read-only store statistics
from `nt-dht`.

Verified readers have a separate engine semaphore for up to 8 MiB of payload, with
two 256 KiB credits per reader and admission limits of 16 readers per engine and four
per torrent. A disk job, a reply in transit and the consumer's `Bytes::from_owner`
wrapper transfer the same credit. Clones and slices keep that credit and admission
alive until the last view drops. The disk-produced allocation is wrapped without
copying. The session reserves the exact extent from the store buffer while a disk
job is pending, then releases that reservation on completion. When store capacity
is contested the torrent actor uses a bounded asynchronous reservation and checks
eligibility again when the grant arrives.

Desktop playback admits two GETs per stream, so eight concurrent GETs can charge at
most 4 MiB of reader payload. Each producer reserves the sole body channel slot
before asking for the next chunk and transfers the engine-owned buffer to Hyper.
The engine credits also cover chunks retained by Hyper and disk jobs draining
after cancellation. HTTP buffers and kernel socket buffers have separate connection
and progress limits. A disconnected player drops its body and cancels the pending pull.

On macOS libmalloc reads `MallocSpaceEfficient` at process startup. LaunchServices sets it to
`1` from the desktop bundle's `Info.plist`, so the original process handles file and URL open
events. For direct launches, both app entry points use `apps/shared/macos_startup.rs` to re-exec
with `MallocSpaceEfficient=1` when the variable is absent, before starting Tokio or Tauri.
Set `MallocSpaceEfficient=0` in the environment to opt out on direct launches. See
[Decisions](DECISIONS.md) for measurements.

## 6. Default parameters

| Area | Default | Source |
|---|---|---|
| Block size | 16 KiB | all reference engines |
| Global connections | `max(200, min(0.6 x fd limit, 500 x max(1, cores/8), 4000))`: 500 on up to 15 cores, 4000 on 64+ *(estimate)* | fd limit + measurement |
| Machine-scaled (`nt_session::Tuning`) | worker threads clamp(cores/4, 4, 16); hasher threads clamp(cores/2, 2, 16); disk threads clamp(cores/4, 4, 8); store buffer clamp(RAM/128, 64 MiB, 128 MiB), 64 MiB if RAM unknown. On Linux, available cores and RAM are capped by the tightest visible cgroup v2 CPU quota (rounded up), `memory.max` and `memory.high` from the process cgroup through the mount root. Explicit config and CLI values win | DECISIONS 2026-11-25, 2026-11-26, 2026-11-29 |
| Per-torrent soft cap | 100 *(estimate)* | Transmission uses 50 |
| Connect rate | 30/s smoothed; seedbox 60/s *(estimate)* | libtorrent `connection_speed` |
| Incoming slack | 10 | libtorrent `connections_slack` |
| Peer list | 3000 (1000 when paused), ~32 B/entry; per-source budgets (tracker 800, DHT 800, PEX 500, manual 600, incoming 300) | libtorrent |
| Reconnect | Failed dials retry after 2 s, 10 s and 30 s, each capped at the configured base, then three times at the base delay. The seventh consecutive failure retires the address after 222 s of scheduled waits at the 60 s default base. A dropped established connection normally uses the base delay. Planned turnover is 4 % / 300 s. | libtorrent (base delay and turnover) |
| Timeouts | handshake 10 s, MSE key exchange 4 s, connect 15 s, request 60 s, piece 20 s, peer 120 s, inactivity 600 s | libtorrent |
| Request queue | see §5 | libtorrent blog |
| Store buffer (global) | `clamp(RAM/128, 64 MiB, 128 MiB)` (see the machine-scaled row below); `nt download --store-buffer-mib` | measured, see DECISIONS.md (libtorrent 100 MiB) |
| Send buffer | high 500 KiB, low ≥10 KiB scaled | libtorrent |
| Receive buffer / peer | start 64 KiB, max 2 MiB | libtorrent, Firefox |
| Disk threads | SSD 4, HDD 2 per device *(estimate)* | |
| Read cache | piece LRU 32–64 MiB *(estimate)* + OS page cache | |
| File handle pool | session-wide LRU with a budget of 512 cached bound handles | `nt-storage` |
| Hasher threads | 2, scaling to cores/2 with backlog; full check on HDD: 1 thread, 4 MiB in flight | libtorrent, RustCrypto #565 |
| uTP | target delay 100 ms, gain 3000, min timeout 500 ms, connect timeout 3 s doubling | libtorrent |
| UDP socket buffer | 4–8 MiB *(estimate)* | |
| Queueing | active downloads 8, active seeds 20, checking 1, active limit 500 *(counts are estimates)* | libtorrent |
| Resume | every 30 s for changed torrents, after fdatasync | qBittorrent #20772, rqbit #735 |
| Allocator | system with `MallocSpaceEfficient=1` on macOS via LaunchServices or as the direct-launch default | measured, see DECISIONS.md |

Hashing: SHA-256 runs ~2.3 GB/s per core with SHA-NI (RustCrypto ≈ ring); without it ring is ~1.8× faster than
`sha2`. Detect at startup and pick the backend with a micro-benchmark.

## 7. Resume data

With a state directory, snapshot the have-bitfield, file state, lifetime counters and bans on the
torrent actor. Sync storage on the disk pool, stat the files, then write the resume record atomically.
Recheck pieces touching missing files or files with changed size or mtime. Keep v2 magnet layers in a
separate `<state_dir>/resume/<hash>.layers` cache and the verified info dictionary in `<hash>.info`.
Recheck saved hybrid pieces with available v2 hashes unless the record indicates that both hashes were verified.

The engine commits the save path and its volume binding together in `torrents.json` on
add and move, including paused and metadata-less entries. If the directory has yet to
be created, the binding comes from its nearest existing ancestor. The session checks
that binding on the open parent handle before creating a missing directory and on the
actual payload directory handle before using it. The session checkpoints the binding
after registration and the start gate, before initial selection or preallocation can touch
payload files. A binding-only record still lets a provably empty torrent skip the checking
queue. Changing paths drops the previous file observations and verified pieces from the
binding record and carries forward the user's pause, sequential mode and priorities.
Moving an unresolved magnet to the same resolved path keeps its existing volume binding.
A user pause during the first binding write lets the initial file check proceed once the
write succeeds, even when no checking slot is available.

On Unix the binding is the canonical mount root of the save directory. The root must
still be a mount boundary, or the filesystem root if originally recorded there, and the
save directory must lie on its device. Device numbers can change across remounts. Any
volume mounted at the recorded Unix boundary can satisfy this check. On Windows the
binding is the volume serial from the open directory handle.

Restoring an existing checkpoint opens the save location without creating it.
Missing or mismatched volumes put the torrent into storage wait. Timer probes, Resume
and Recheck check the same binding, and Recheck can accept missing files on it. External
file priority changes return a storage error during the wait. A terminal selection error
also answers priority requests queued behind the failed operation. Recovery retries an interrupted
initial selection and restores the last applied selection after a failed caller edit. A damaged
checkpoint uses the binding from the torrent list, if present. A valid legacy checkpoint without a durable
pin, including a Unix device-number record, needs at least one nonempty file matching the
saved size and mtime, plus the files required for wholly owned verified pieces. A payload stat
error checks the bound root before classifying it as a storage outage. If the root is verified,
adding the torrent reports the file error and preserves the checkpoint. Live root checks compare
the current path's directory identity and, on Unix, the mount identity with the original handle.
An ambiguous location waits for evidence. To choose another location for an ambiguous
legacy torrent, remove the torrent while keeping its files and add it again.

The torrent actor publishes `TorrentStats::waiting_for_storage` with the first storage-wait
error snapshot. Both CLI download commands keep waiting while the actor tries to restore the
binding.

A storage move drains transfers before touching the files. A completed rename carries verification
for the staged extent when the file identity, length and available modification time still match
at approval. Other renamed, copied and adopted files require a hash check of their overlapping
pieces through the rebound selective storage, including retained parts.
The checkpoint describes diverted files as absent, so a present file is checked on restart if
it replaces parts-store reads.
Missing required extents clear their pieces without a hash job. The installed layout prepares
wanted files and checks their exact lengths before seeding, including moves that need no hashes.
Undo rechecks the restored layout conservatively. The actor keeps the move pending through
verification and checkpointing. If the initial check is deferred, the move atomically replaces
the old resume record with an invalidated one carrying the installed save path and volume before
reporting success. The invalidation preserves the saved sequential setting unless it was explicitly
set in the current session. The actor also applies that setting to its picker before the deferred
check starts on the installed layout.
Relocation preserves the timestamp of the torrent's first completion.

After confirmed storage loss, atomically mark the last checkpoint for revalidation in the
state directory. The marker is ordered with checkpoint writes and recovery waits for it to
be recorded. It retains saved piece candidates, file observations, volume and settings.
On a candidate payload error, the disk worker checks the live bound directory against
a fresh, non-creating open of the configured path and verifies the recorded volume.
Only a failed binding check enters storage recovery. A checkpoint payload error on a
verified root leaves the last good record intact and makes the torrent eligible for
Recheck. This also applies during shutdown. Descriptor exhaustion stays transient,
and parts-store and resume-record errors stay on their own error paths. Storage decisions
are logged at WARN with the failing operation, available file context and OS error.
At a maintenance tick, a payload write or flush pending for at least 20 seconds can
trigger a root check on a dedicated thread, independent of the disk pool. Consecutive
ticks with an overdue job in the same storage generation form one stall episode. The
actor logs one WARN at the start and one INFO on the first tick with no overdue jobs in
that generation. A healthy probe leaves the episode open while jobs remain overdue.
Each torrent keeps one stall probe in flight and ignores results from an older storage
generation. Only a check that returns a failed binding enters the same recovery path. A
check that has not replied after another 20 seconds logs a separate warning once. It can
hang on a removed device or queue behind writeback on a slow healthy disk, so the delay
alone never counts as a lost location. It keeps its slot until it replies, so a hung
check never starts another thread.
A healthy binding leaves the torrent running and allows another probe after 20 seconds.
Writes issued for an older storage generation do not trigger probes.
Shutdown retries an unrecorded marker. If the retry fails, it atomically moves the
checkpoint to its recovery name. Loading a recovery checkpoint retains the binding and
requires revalidation. A newer published checkpoint takes precedence. If neither operation
finishes successfully, the checked shutdown methods on the session and torrent handle
return an error, including on timeout.
Once the old I/O drains, the actor swaps storage and resets the picker in the same turn.
Uploads and range reads can only use a piece after the bounded checker reads and hashes it
on the new binding. An established torrent hashes its pre-loss have-set, including skipped
pieces. An interrupted initial check or a restart from a marked record hashes wanted pieces
and saved candidates, with no partial blocks restored from that record. Live recovery applies
this rule even if the state directory disappeared and an unmarked checkpoint later returned.
Explicit Recheck still hashes every piece. The next successful checkpoint records the new
verdicts and clears the marker. Downgrading to an older client while recovery is pending is unsupported.

A move drains a pending completion flush even if the wanted set changes. Only the flush for
the latest completion can publish it as durable.

Checkpoint partial maps only for write-through blocks received by the picker and written before the
snapshot. On load, require each real file touched by the piece to exist at its exact length. Mtime
does not gate partial maps. After the initial check, restore remaining maps with `Picker::restore_partial`
and continue write-through. Restored blocks carry no sender. Verify the complete piece before accepting it.

Torrent control (`TorrentHandle::{pause, resume, recheck, reannounce}`, nt-session `torrent/control.rs`).
Pause keeps the torrent registered (output reservation, info hash, picker state) but closes every peer
and web seed, refuses and makes no connections, sends `stopped` and leaves the DHT, drops late blocks
and writes a record with `paused` set (`ResumeData::paused`); `TorrentState::Paused` is published and the
underlying state is kept for `resume`. A record's paused bit does not apply once `pause`/`resume` was
called. Recheck closes the peers, waits until in-flight writes, hashes, reads and the checkpoint are done,
replaces the resume record by one that trusts nothing (no have-set, no file states; a crash mid-recheck then restarts with a full check), replaces the picker, and re-runs the full check without the record; partial-piece state is rebuilt from
nothing. Reannounce forces a tracker announce (`force_reannounce`: a tracker's `min interval` and our floor
still hold) and a DHT lookup; ignored while paused or checking. The public `nt-api` is unchanged.

Sequential and streaming (`TorrentHandle::{set_sequential, set_streaming_range, clear_streaming, read_range}`,
nt-session `torrent/streaming.rs`). `set_sequential` sets `Picker::set_sequential` (ascending order within each
priority, with `Skip` excluded) and is saved in the resume record. `set_streaming_range(file, offset, len, rate)`
maps the file range to torrent bytes and gives the read-ahead pieces deadlines through
`DeadlineScheduler::byte_range_deadlines`. Read-ahead is the playback rate times the 90th percentile
of open, useful peers' estimated piece fetch times (smoothed request latency plus one piece at
the measured download rate), with floors of two seconds of playback and two pieces. The caller's
length, the file end and 128 MiB cap the window. The actor can extend it once per second as
estimates change, preserving the playback origin. A new range sets a new origin and returns
pieces it leaves behind to the regular picker.

The actor learns per-peer request-to-block latency from matched streaming arrivals with an EWMA
weight of 1/8. Each sample uses the scheduler's dispatch time and the peer's existing receive
timestamp, before store-buffer backpressure. Until measurements exist, it uses 150 ms and
64 KiB/s. The scheduler also counts
bytes already queued, including ordinary work, and uses the peer's current pipeline capacity.
Availability replacements release only requests for withdrawn pieces. A peer's `WantBlocks`
pull uses `pick_time_critical_with_actions` first, then the regular picker with the window masked
out. While deadlines are active, the actor also polls eligible peers every 250 ms, including
full pipelines. A full peer can replace one later-deadline request per second. If an
in-flight request is expected to miss and an alternative can still meet the deadline, the
scheduler can issue one extra copy, up to four per peer per rolling second. The first arrival
cancels the other copy through the usual peer CANCEL path. With no active range there is no
streaming timer, per-block timestamping, allocation or request bookkeeping.

Windows are transient. Pause, recheck and a metadata change drop them.
`read_range(file, offset, len)` (at most `MAX_READ_RANGE` = 8 MiB, at most 64 waiting
per torrent, refused with `StreamError::{Busy, Skipped, ...}`) waits until every covering piece is verified,
reserves the bytes in the store buffer and reads through the disk pool. Admission checks the applied file
priority, including when a wanted neighbour shares a verified piece. The actor rechecks that priority and
the storage binding before delivering the result. Dropping the future cancels the wait. Issued reads
release their store reservation when the actor handles completion. Neither
call makes pieces arrive sooner: pair `read_range` with `set_streaming_range`. `nt-engine` maps
`SetSequential`, `SetStreamingRange` and `ClearStreaming` to these calls and reports `TorrentRow.sequential`.

The verified-reader path in `torrent/readers.rs` validates a file-relative cursor and
submits one disk read within the current piece. Metainfo offsets handle v1 shared
boundaries, v2 alignment and hybrid padding. A disk completion carries its request
ID and the storage generation to the owning torrent actor. The actor rechecks the
generation, storage availability and file priority before handing out the chunk.
The existing range-read drain counts include issued chunks. Prepared removal,
recheck and relocation hold new submissions. Committed removal invalidates the
original entry capability, including for keep-files removal. A rollback keeps it
live. Reads waiting through a move use the settled binding. Storage loss fails
waiting reads and rejects obsolete completions.

Playback reuses the explicit scheduler, estimates and 128 MiB byte cap, with a
further cap of 1,024 pieces. It advances once the cursor reaches half the window,
preserving overlapping deadlines and reservations. A seek starts a fresh origin,
and the piece under the cursor is the scheduler's blocking piece until verified
or abandoned. The newest open or seek owns the automatic window. Older readers
continue passively, while an explicit range or clear command supersedes the
current automatic lease. The torrent actor checks reader liveness on input and
maintenance so a full mailbox cannot hide a released lease. Playback resumes a
paused torrent through the persistent engine Resume path and holds for queue
admission. A later manual pause wins until a new playback open or seek.

File selection (`AddTorrentOptions::file_priorities`, `TorrentHandle::{set_file_priorities, set_file_priority}`,
BEP 53 `so=`, nt-session `select.rs`
and `torrent/selection.rs`). A piece's priority is the maximum over the non-pad files it overlaps
(`Skip < Low < Normal < High`); pieces that touch only padding stay `Normal`. A change runs in two phases: the
storage side on the blocking pool (`Selection::apply`), then the picker (`Picker::set_priorities`), per-peer
interest (`Need::*_wanted`, skipped pieces are never needed) and completion. The initial check waits for a
pending change and scans wanted pieces that the resume record did not verify, including shared boundary pieces.
An explicit recheck scans every piece. `TorrentState::Finished` (session only; `nt-engine` reports it as `Seeding`, so `nt-api` is
unchanged) means every wanted piece is verified, flushed and the wanted files pass `VerifyLengths`; it becomes
`Seeding` when every piece is there and `Downloading` when a skipped file is wanted again.
`TorrentStats::{pieces_remaining, is_durable_finished}`; `wait_complete` waits for the latter.
Skipped files are not created: `SelectiveStorage` wraps `BoundFileStorage`, and a skipped file that is absent
from disk is *diverted*. Pieces shared with a wanted file must still be downloaded and verified whole, so the
skipped file's bytes of such a piece go to a per-torrent parts store (`<state_dir>/parts/<info-hash>.parts`,
one `piece_length` slot per boundary piece, plus `.idx` listing the pieces in slot order; in memory without a
state dir), not into the save directory (so the bound-root rules do not apply to it). Unskipping copies the
file's first and last piece out of the parts into the real file; a write into the interior of a diverted file
(a piece that was in flight when it was skipped) creates it the same way. Each merge batch
syncs its writes before finishing. A new storage binding rewrites any unsynced boundary bytes
from the parts store before rechecking the payload. The parts store is deleted after all merges
are synced and no file uses it, and every removal deletes it too
(`Session::remove_torrent_state`). Requests that wait behind a running change coalesce into one job (every
caller gets the shared result and a request builds on the newest target); past 64 waiting callers a request
fails with `FilePriorityError::Busy` (`CommandErrorCode::Busy` in nt-engine). A length verdict computed under
an older selection is discarded and decided again. A skipped file that already exists serves its
boundary bytes from the real file. A write extends it only to the end of the written slice.
`VerifyLengths` ignores skipped files. Wanted zero-length files are created after the initial
priorities are applied or when the file is unskipped. Priorities are in
the resume record (`file_priorities`, one byte per layout file: 0 skip, 1 low, 4 normal, 7 high) and are
restored before the check, also from a record whose pieces are not trusted. For a stopped torrent,
the engine resolves file priorities from the checkpoint and falls back to the add-time selection.
The parts index loader allows four bytes per torrent piece and a torn tail of up to three bytes.
An oversized index, duplicate piece number or out-of-range piece number resets the parts store.

Persist remote IP bans across disconnects and restarts. `ResumeRecord::ban_metadata` stores optional
reason and Unix timestamp by banned IP. Older records can omit metadata. Loopback bans stay in memory
and key on endpoint so tests and local swarms can distinguish peers on the same IP. The actor keeps
at most 16,383 bans per torrent and evicts the oldest first. The resume encoder keeps the newest
16,384 remote bans and their matching metadata if a caller supplies an oversized snapshot.

## 8. Testing and benchmarking

1. Unit + proptest for sans-IO crates (picker invariants, merkle trees, codec round-trips); **cargo-fuzz** for every untrusted-input parser.
2. `nt-sim`: deterministic simulation — virtual time, packet loss, latency, slow disk, crash injection.
3. criterion micro-benchmarks: picker at 10³–10⁶ pieces, hash backends, codec, UDP mux.
4. Use the load harness for fairness, the comparison harness for wall time, CPU and RSS, and the interop
   matrix for byte-identical transfers across hash versions, transports and client roles (see
   `scripts/compare/` and `scripts/interop/`).

Before merging a PR, run the local gates on the maintainer's Mac (fmt, workspace Clippy and tests,
and `cargo deny check --warn unmaintained`), complete review and report the test count in the PR.
GitHub Actions is manual (`workflow_dispatch`). See [CONTRIBUTING.md](../CONTRIBUTING.md#quality-gates).

Required scenarios: 1 torrent at 10 Gbit/s on loopback; 50 torrents × 100 peers at mixed speeds; 2000+ idle
connections; small-file v1 torrent; HDD / network drive; WAN emulation with uTP (`tc netem` / macOS `dnctl`);
`kill -9` mid-download then verify resume. The engine exports counters and gauges from day one (optionally Prometheus).

## 9. Risks and open questions

- Actor round-trip cost for block bookkeeping (mitigated by batching; must be measured).
- Own uTP implementation (LEDBAT, clock drift, MTU probing, coexistence with TCP).
- tokio on Windows (IOCP control) — measure.
- Filesystem quirks: sparse files on btrfs, antivirus on Windows, fragile resume files.
- Open: RC4 CPU cost when encryption is required.
