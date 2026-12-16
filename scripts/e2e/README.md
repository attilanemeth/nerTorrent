# Web UI end-to-end run

Drives the shared `ui/` front end, served by `ntd`, in headless Chromium with Playwright. Everything
runs on `127.0.0.1`: a tiny HTTP tracker (`tracker.py`), a seeder `ntd` and the `ntd` under test, with
DHT, LSD, PEX, port mapping and update checks off. No traffic leaves the machine, so it is safe in a
cloud container (it is not a real-swarm test).

```sh
cargo build --release -p ntd -p nt-cli
scripts/e2e/run.sh
```

Needs Node 22+, Python 3, `curl`, and Playwright with Chromium (`npm i -g playwright` and
`npx playwright install chromium`, or set `PLAYWRIGHT_MODULE` to an existing install). The run
generates about 370 MiB of random payload in `E2E_WORK` (default: a new temp directory) and writes
screenshots to `$E2E_WORK/shots` (`E2E_SHOTS` to change). `NT_BIN` points at another build. It takes
about two minutes and uses ports 6969, 8000, 9091, 9191, 51001 and 51002.

| File | Covers |
| --- | --- |
| `core.e2e.mjs` | login, adding several `.torrent` files, pasting many links (magnets, torrent URL, duplicates), download from the local swarm, pause/resume, detail tabs, row menu, remove with data |
| `columns.e2e.mjs` | Added column by default, column chooser, resize, drag and menu reorder, sort, layout kept after reload and daemon restart, reset |
| `settings.e2e.mjs` | speed limits, alternative speed toggle and schedule, queue and seeding goals, label folders (allowed dirs), proxy (save, reload, validation), appearance |
| `layout.e2e.mjs` | toolbar, filter and status bar at 1000/720/600/480 px, phone layout, dark and light screenshots |

Settings are checked in the reopened sheet, after a reload, and through Transmission RPC where it
exposes them. Each file fails on any page error or unexpected console error. A known bug is marked
as a `todo` test with its issue number, so the run stays green until the fix lands; remove the
`todo` option in the fix PR.

Out of scope (desktop only, check by hand on the Mac): the Tauri WebKit look, native menus, tray,
file pickers, Finder drag and drop, file associations, playback, signing and the updater.
