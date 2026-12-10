# Roadmap

Status: M1–M4 done; 0.1.0 released 2026-12-01, 0.2.0 on 2026-12-04 and 0.2.1 on 2026-12-08. The next
release is **0.3.0** (see below; there is no 0.2.2). The M1–M4 sections are kept as the history of the original plan.

## Next: 0.3.0 — fixes and a few everyday features

0.3.0 is released when the work below is done, not on a date. Tracked in the `v0.3.0` milestone.

**Fixes**

- `ntd`: document and expose UPnP / NAT-PMP port mapping, off in Docker, checked on a real router (#526).
- Release tooling: negative cases in the AppImage tool checks no longer show up as red error annotations (#522).
- Windows: verify which OS errors a removed drive or network share reports (#447), and test the release on a
  Windows VM as the last step before tagging.

**Features**

- Add a torrent from an HTTP(S) link, and drop or paste magnet and torrent links onto the window (#385).
- Watch folders that add `.torrent` files automatically, in the desktop app and in `ntd` (#380).
- A separate folder for incomplete downloads, with an automatic move once a torrent is complete (#382).

**Before the release**

- Compare throughput, CPU per GiB and memory against 0.2.1 on a simulated network; no regression beyond noise.

## Done: 0.2.1 — bug fixes and performance

Released 2026-12-08 with bug fixes and robustness work only: no false "drive lost" rechecks at quit, removal
that no longer blocks the UI on slow disks, a fairer global download limit, paged file lists, bounded update
downloads, verified AppImage build tools, phone layout and accessibility fixes, and hardening of the web
listener and release signing. See `CHANGELOG.md` for the full list.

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
