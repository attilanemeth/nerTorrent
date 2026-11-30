# Roadmap

Status: draft (2026-11-24), pending maintainer approval. Estimates assume 2–3 parallel implementation agents
and depend on how fast each milestone is tested on the maintainer's machine. A milestone starts only after the
previous one is approved.

## M1 — Foundations, measurement, engine core (CLI) · ~1–1.5 weeks

- Cargo workspace, `rust-toolchain.toml`, CI (fmt, clippy, test) on Linux, macOS, Windows.
- `nt-bencode`, `nt-core`, `nt-metainfo` (v1 + v2 + hybrid), `nt-hash`, `nt-wire` (BEP 3, 6, 10), `nt-tracker` (HTTP + UDP),
  `nt-storage` (pread/pwrite, store buffer), `nt-picker`, minimal `nt-session`, `nt-cli`.
- Fuzz targets for every parser; `nt-sim` skeleton; `nt-bench` with first micro-benchmarks; local swarm harness.
- **Done when:** a .torrent file downloads correctly from the CLI on all three OSes, and the first benchmark numbers vs libtorrent / rqbit exist.

## M2 — Full engine · ~1.5–2 weeks

- `nt-dht`, magnet links (BEP 9), PEX (BEP 11), `nt-utp`, UPnP / NAT-PMP, MSE/PE, `nt-resume`, bandwidth manager,
  connect scheduler, per-torrent choker (a global one stays optional), queue manager, streaming deadline scheduler.
- **Done when:** an Ubuntu ISO magnet link downloads; the "50 torrents × 100 peers" and "2000 idle connections" scenarios pass;
  `kill -9` + resume is correct; numbers are close to qBittorrent / libtorrent on the same machine.

## M3 — Desktop app · ~1 week

- Tauri 2 app on `nt-api`: torrent list, add (file, magnet, drag and drop), pause / resume / delete, speed limits,
  settings, tray icon, `magnet:` link handling. Prototype engine-runtime + Tauri coexistence first.
- Torrent creation (maintainer request, 2026-11-24): a v1 / v2 / hybrid metainfo builder in `nt-metainfo`
  (hashing on the hasher pool, never on tokio workers), `nt create <path> [-o FILE] [--tracker URL]...
  [--piece-size N] [--private] [--v1|--v2|--hybrid] [--comment ..] [--web-seed URL]`, and a "Create torrent"
  dialog in the app (progress, cancel, optional start seeding). Builder and CLI may land during M2.
- **Done when:** usable for daily use on all three OSes; a torrent created by `nt create` / the dialog
  downloads in libtorrent and rqbit (v1 and hybrid).

## M4 — Unique feature and release · ~1 week

- The chosen unique feature (default proposal: watch while downloading, on top of the streaming scheduler).
- Installers (.dmg, .msi, AppImage / .deb), auto-update, 0.1 release.
