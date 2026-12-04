# nt-resume

Resume snapshots save verified progress and torrent settings across restarts. The
codec, file-state comparison, and checkpointer run independently of the session.

## Checkpoint lifecycle

1. Mark dirty torrents with `Checkpointer::mark_dirty`. Use
   `request_immediate` for pause or remove and `request_shutdown` to make
   pending work eligible before exit.
2. Call `take_due(now)` to get torrent identities in dispatch order. Periodic
   rounds are 30 seconds apart, and the configured limit caps both dispatches
   per round and concurrent writes. If a round fills up, remaining periodic
   work rolls over in order. Urgent work can run as soon as a slot is free.
   Each torrent has at most one waiting identity across the two queues, so
   the number of torrents in the session bounds the waiting set.
3. On the disk thread pool, sync the torrent data before capturing the matching
   have bits, partial block maps, and on-disk file states. Then run
   `ResumeData::encode` (or `ResumeRecord::encode` to include ban metadata) and
   `write_atomic`. The caller owns the disk job queue
   and its byte budget. Report each result through `Checkpointer::complete`.
   Changes during a write remain pending. Failed writes normally retry in the
   next round, and lifecycle callers can request an urgent attempt. During
   shutdown all remaining work and retries are eligible as slots free up.
4. Restore with `load` or `load_record` on the disk thread pool. `load_record`
   also returns ban metadata. `None`, `LoadError::Corrupt`,
   and `LoadError::WrongTorrent` tell the caller to perform a full recheck.
   `LoadError::Io` reports filesystem failures. Compare the record's piece and
   file counts with trusted metainfo before reusing it.
5. Pass observed file states and a file-index-to-piece-range function to
   `validate_against`. Compute ranges using metainfo offsets and file lengths.
   A file starting at byte offset `offset` with nonzero length `size` covers
   `offset / piece_length .. (offset + size).div_ceil(piece_length)`. Use an
   empty range for virtual padding or empty files. A missing observation calls
   for rechecking that file. Drop any partial maps for overlapping pieces and
   validate the remaining block counts against actual piece lengths. Verify
   cached v2 piece layers against metainfo roots before using them.

The application creates and owns the resume directory. A single writer per
torrent preserves update ordering. An empty `<name>.lock` file serializes
overlapping writes and stays in place so every writer locks the same file.
Before staging a checkpoint, the writer removes abandoned `<name>.tmp` and
legacy `<name>.*.tmp` siblings for that torrent. It stages the new checkpoint
in `<name>.tmp`, syncs it with `File::sync_all`, and renames it over the final file.
On Unix it syncs the directory after the rename. Windows uses the replacement
semantics of `std::fs::rename` (MoveFileEx-style) without directory fsync.
Load considers only the final file. Filenames are
`v1-<sha1>.resume`, `v2-<sha256>.resume`, or
`hybrid-<sha1>-<sha256>.resume` using lowercase hex.

## Record format, version 1

One bencoded dictionary in canonical key order, followed immediately by the 32
raw bytes of SHA-256 over the exact dictionary bytes. This reuses the workspace
hasher and detects truncation or corruption, including corruption in fields the
reader ignores. The checksum provides integrity against accidental corruption.
The decoder ignores unknown keys and rejects unsupported versions.
Ban metadata extends v1 with an optional key. Older readers still get the banned
IPs from `banned`, and records written before the extension load with an empty
metadata map. Use `ResumeRecord` when reading and rewriting metadata.

| Key | Encoding and default |
| --- | --- |
| `version` | Required integer, currently 1. |
| `info_v1`, `info_v2` | Raw 20- and 32-byte strings. At least one is required. Both represent a hybrid. |
| `save_path`, `save_path_encoding` | Required nonempty, NUL-free path. UTF-8 by default. Encoding tag 1 is Unix native bytes and tag 2 is Windows UTF-16LE, used only for non-Unicode paths and read on the matching platform. |
| `save_volume` | Optional tagged byte string. Tags 1 (legacy Unix device number) and 2 (Windows volume serial) carry a big-endian u64. Tag 3 carries the Unix mount root path, preceded by its encoding byte (0 for UTF-8, 1 for native Unix bytes). |
| `piece_count`, `have` | Required integer and MSB-first bit string with zero spare bits. |
| `hybrid_verified` | Optional integer 1 if all saved hybrid pieces passed both hashes. Absent or 0 requires rechecking pieces with available v2 hashes. |
| `files` | Required byte string of 20-byte entries in metainfo order. Each has a big-endian u64 size, i64 Unix seconds, and u32 nanoseconds. Seconds zero and nanoseconds 0xffffffff signal missing mtime. |
| `partial` | Dictionary from big-endian u32 piece index to big-endian u32 block count followed by an MSB-first bit string. A map must be nonempty and incomplete, with its piece absent from `have`. Defaults to empty. |
| `piece_layers` | Dictionary from 32-byte v2 pieces root to concatenated 32-byte hashes, with at least two hashes per layer. The total number of stored hashes is at most `piece_count`. Defaults to empty. |
| `stats` | Dictionary. `uploaded`, `downloaded`, `active_secs`, and `seeding_secs` are big-endian u64 byte strings, zero by default. `added_at` and `completed_at` are optional Unix seconds as bencode integers. |
| `file_priorities`, `piece_priorities` | Byte strings with one value in 0–7 per file or piece. Empty or omitted uses the caller's default. |
| `banned` | List of 4-byte IPv4 or 16-byte IPv6 addresses in network order. Defaults to empty. |
| `ban_metadata` | Optional list of dictionaries with `ip` in the same address format, an optional `reason` (u32 integer), and an optional `timestamp` (i64 Unix seconds supplied by the caller). Each metadata IP must be unique and occur in `banned`. Omitted metadata defaults to an empty map. |
| `trackers`, `url_seeds` | Tracker tiers are ordered lists of nonempty URL lists. URL seeds are a URL list. URLs must have a host; original UTF-8 spelling and order are retained. Defaults to empty. |
| `queue_position` | Optional u32 bencode integer. |
| `paused`, `auto_managed`, `sequential`, `streaming` | Integer 0 or 1. Defaults to false. |

The decoder caps total input at 32 MiB (including SHA-256), nesting at 16, and
bencode tokens at 262,144 before allocating the parse tree. It accepts up to
8 million pieces, 1 million files, and 65,536 layer roots. Partial maps, banned
IPs, and ban metadata each have a 16,384-entry limit. The limit is 1,024 trackers
across all tiers and 1,024 URL seeds. Block counts are bounded by the number of
16 KiB blocks in a u32-sized piece. The path limit is 128 KiB and each URL is
limited to 8 KiB. For oversized ban lists, `encode` retains the newest 16,384
entries and their matching metadata. Timestamps take precedence when present,
and ties use list order, oldest first. Other fields must fit the format limits.

## Local verification

```sh
cargo test -p nt-resume
cargo check --manifest-path fuzz/Cargo.toml --bin resume
cargo +nightly fuzz run resume
cargo bench -p nt-bench --bench resume
```
