# Roadmap

Status: M1–M4 done; 0.1.0 released 2026-12-01, 0.2.0 on 2026-12-04, 0.2.1 on 2026-12-08, 0.3.0 and 1.0.0 on
2026-12-10. Later work is planned per release in GitHub milestones and issues. The M1–M4 sections are kept as the
history of the original plan.

## Next: 1.1.0 — everyday features and playback while downloading

Merged on `main`, not released yet: playback of audio and video while they download in the desktop app,
through an external player such as VLC, IINA or mpv (#587, on top of the engine's file reader #406);
alternative speed limits with a weekly schedule (#379); default download folders per label (#387); a full
Files tree for large torrents with folder priority (#367); proxy settings in the desktop app and web UI
(#348); opening finished files from the Files tab (#578); suspicious-file warnings (#570); the `nt` CLI
waiting for a missing drive (#553); and a single warning for a stalled slow drive (#552). Proxying UDP
traffic (UDP trackers, DHT, uTP) is still open (#407).

## Done: 1.0.0 — Microsoft Store launch

Released 2026-12-10 with the features of 0.3.0 plus a Microsoft Store package for Windows (MSIX, signed by the
Store, updated by the Store instead of the in-app updater). The version starts at 1 because Store package versions
cannot start with 0; app and Store versions stay the same from now on. Later stable releases are submitted to the
Store automatically.

## Done: 0.3.0 — fixes and a few everyday features

Released 2026-12-10: adding torrents from HTTP(S) links and by drag-and-drop or paste (#385), watch folders (#380),
a separate folder for incomplete downloads (#382), documented router port mapping in `ntd` (#526), and Windows
handling of removed drives and network shares (#447, #549), checked on a Windows VM before tagging. Throughput, CPU
and memory matched 0.2.1 on a simulated network.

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
