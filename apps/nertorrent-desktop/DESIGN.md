# nertorrent desktop design

Binding visual spec for `ui/`. The coordinator amendments are merged in below and win where they differ.

## Window and layout

- Use static HTML, CSS, and vanilla JS in the Tauri 2 webview. Keep native window chrome and place the toolbar directly below the title bar.
- Use a three-row grid: `40px minmax(0, 1fr) 22px`. The table viewport owns both scroll axes. Its `26px` column header stays visible during vertical scrolling.
- Use flat, solid surfaces. Reserve rounded corners for controls, menus, and sheets. Use Lucide outline icons at `16px`, `1.5px` stroke, with `currentColor`.

## Tokens

- Font stack: `-apple-system, BlinkMacSystemFont, "Segoe UI", system-ui, sans-serif`. Table and controls `13px/18px` (amended: toolbar 40px, header 26px, row 26px, status bar 22px), headers and status `12px/16px`, sheet titles `15px/20px`. Weights `400` and `600`.
- Spacing grid: `4, 8, 12, 16, 24px`. Use `8px` horizontal cell padding, `12px` toolbar and status padding, and `16px` sheet padding.
- Radii: table rows `0`, controls `4px`, menus `6px`, sheets `8px`. Use `1px` CSS hairlines. Use `--rule` between regions and rows, `--border` around controls and floating surfaces. Avoid doubled edges and vertical table rules.
- Follow the system appearance by default. A Light or Dark setting overrides it. `--accent` is the sole interaction hue. State colors apply only to small indicators.

```css
:root, :root[data-theme="light"] {
  color-scheme: light;
  --canvas: #ffffff;    --chrome: #f4f4f5;    --panel: #ffffff;
  --text: #202124;      --muted: #565c63;     --disabled: #737980;
  --rule: #e2e3e5;      --border: #858b93;    --track: #dfe2e6;
  --hover: #f2f3f4;     --pressed: #e3e5e8;   --inactive-selection: #e6e8eb;
  --accent: #245fa8;    --selection: #dfebfa; --on-accent: #ffffff;
  --downloading: #476c93; --seeding: #427151; --paused: #6d737b;
  --checking: #826627;  --error: #a23d39;     --metadata: #716185;
}
@media (prefers-color-scheme: dark) {
  :root:not([data-theme="light"]) { color-scheme: dark; }
}
:root[data-theme="dark"] { color-scheme: dark; }
```

Apply the following variable overrides to both dark selectors above.

```css
--canvas: #202225;    --chrome: #292b2f;    --panel: #2d3034;
--text: #eceef0;      --muted: #b2b7be;     --disabled: #949aa2;
--rule: #393c41;      --border: #747b84;    --track: #43484f;
--hover: #2c2f33;     --pressed: #393e45;   --inactive-selection: #383d44;
--accent: #91bbef;    --selection: #2d425b; --on-accent: #172536;
--downloading: #91aeca; --seeding: #8eb79a; --paused: #a0a5ad;
--checking: #c1ab76;  --error: #e1948e;     --metadata: #b2a2c5;
```

## Toolbar and status bar

- Toolbar on `--chrome`, with a bottom hairline. From left: Add File (`file-plus-2`), Add Magnet (`magnet`), `16px` vertical separator, Pause (`pause`), Resume (`play`), Remove (`trash-2`). Pin Settings (`settings`) to the right.
- Icon buttons are `32×32px` with `4px` gaps, transparent at rest, `--hover` on hover and `--pressed` while pressed. Give each an accessible name and tooltip. Disable actions when no selected torrent qualifies.
- Status bar on `--chrome`, with a top hairline. Show torrent count and, when applicable, selected count at left. Align aggregate download and upload rates at right with `arrow-down` and `arrow-up`, accessible direction labels, and tabular digits.

## Torrent table

| Column in default order | Default width | Alignment and content |
|---|---:|---|
| Name | Remaining width, min `192px` | Left. Single line, end ellipsis, full name on hover and accessible by keyboard. |
| Labels | `140px` | Left. Comma-separated, muted, end ellipsis; `—` when none. See "Filter bar and Labels column". |
| Size | `88px` | Right. IEC units, e.g. `1.4 GiB`. |
| Progress | `132px` | Bar plus right-aligned percentage. |
| State | `144px` | Left. `6px` state dot, `8px` gap, plain-text label. |
| Down / Up | `96px` each | Right. IEC units per second. |
| Peers | `60px` | Right. Connected peer count. |
| ETA | `76px` | Right. Compact duration, e.g. `12m 08s`. |
| Added | `136px` | Left. Local date and time (`YYYY-MM-DD HH:MM`), with full local date and time on hover. |
| Completed | `136px` | Left. Same date format as Added. Hidden by default. |
| Ratio | `80px` | Right. Two decimal places. Hidden by default. |
| Seeds | `72px` | Right. Connected seed count. Hidden by default. |
| Queue | `80px` | Right. One-based queue position with a `#` prefix. Hidden by default. |

- Widths include padding. Name stays first and visible. Use the header menu to choose, move, or reset columns, and drag headers or their right edges to reorder or resize. The table scrolls horizontally below the combined width of visible columns (`1168px` by default, using the minimum width of flexible Name). Align headers with cell content and use tabular digits for numeric values and dates.
- Rows are `26px` high with one bottom hairline. Use `--text` for values and `--muted` for unavailable values (`—`). Preserve meaningful zeroes.
- Each header has a sort button. Reserve space for a `12px` chevron, visible on the active column. Default to Name ascending. Repeated activation reverses direction. Sort numbers by underlying value, keep unknowns last, and preserve selection by torrent ID. Save the layout and sort in the app webview's local storage.
- Progress uses a `4px` solid track, `2px` radius, and proportional `--accent` fill. Leave `8px` before a fixed `4ch` percentage field. Keep known progress visible when paused. For unknown progress, show an empty track and `—`.
- State labels are **Downloading**, **Seeding**, **Paused**, **Checking**, **Error**, and **Fetching metadata**. Use the corresponding token for the dot and `--text` for every label.
- Hover uses `--hover`. Selected rows use `--selection` across their full width, including on hover. When the window loses focus, use `--inactive-selection`. Keep text and progress legible in both selections.
- Empty table: keep headers and status visible. Center “No torrents” and one **Add File…** button in the viewport.

## Filter bar and Labels column (amendment, binding)

- The window grid becomes `40px 32px minmax(0, 1fr) 22px`: toolbar, filter bar, table and detail, status bar. The filter bar is `32px` high on `--chrome` with a bottom hairline, `12px` side padding and `8px` gaps. It replaces the toolbar's name field: the `160px` search moves to the right end of the filter bar (`24px` high, same `search` icon, placeholder "Filter"); ⌘/Ctrl+F still focuses it.
- Left to right: a segmented state filter, a label select, then the name search.
  - Segmented control: `24px` high, `1px` `--border`, `4px` radius, `1px` `--rule` dividers, buttons **All**, **Downloading**, **Seeding**, **Paused**, **Error**, each `12px/16px` text with a muted tabular count after it (`Downloading 3`). Active button: `--selection` background and weight `600`; hover `--hover`; pressed `--pressed`. Buttons expose `aria-pressed`. Downloading also covers Fetching metadata; Checking, Queued and Moving appear only under All. Counts respect the label and name filters but not the state filter.
  - Label select: `24px` high native select, first option "All labels", then every label in use, deduplicated and sorted ignoring case. A label that no torrent has any more resets the filter to All labels. Matching ignores case.
  - Name search: filters as you type (case-insensitive substring); Escape clears it and returns focus to the table.
- Filtering keeps the selection but hides its hidden part from every action: Pause, Resume, Remove, the context menu, the detail pane and the "N selected" count use only visible selected rows; clearing the filter brings the hidden ones back. When nothing matches, the table shows "No matching torrents".
- **Labels column**, second by default at `140px` (header "Labels", sortable like the others). Show labels as plain comma-separated text in `--muted`, with end ellipsis and the full list as a tooltip. Show `—` when the torrent has none. Sorting is case-insensitive on the joined text, with torrents without labels last in both directions.
- **Labels…** (context menu, after Seeding Goals…) opens a `400px` sheet titled "Labels" (subtitle: torrent name or "N torrents"). Body: the current labels as removable chips (`22px` high, `1px` `--border`, `4px` radius, `--canvas` fill, `12px` text, a `16px` `x` button; not colored pills), then an "Add label" field with a datalist of the labels in use. Enter adds the typed label (a comma separates several; duplicates ignoring case are skipped); Enter on an empty field saves. Cancel / Save; an engine rejection (too many labels, too long, forbidden characters) shows as an inline `--error` line and keeps the sheet open. For several torrents the sheet edits a delta: it shows the union of their labels, and a label only some of them have is shown in `--muted` with a count (`tv-sonarr (2 of 3)`). Removing a chip removes that label from every selected torrent, adding one adds it to every selected torrent, and untouched labels stay as they are on each torrent (a partial label stays partial). Save calls `set_labels` once per group of torrents that end up with identical labels.

## Sheets, menu, and drop target

- Sheets open centered near the top of the content area, `400px` wide (`460px` for Settings), capped at viewport width minus `32px`. Use `--panel`, a `1px` border, a left-aligned title, and right-aligned footer buttons. Make the background inert.
- **Add Magnet** — labeled, full-width “Magnet link” input, then Cancel and Add. Focus the input on open. Enter submits. Keep invalid input in place and associate a concise inline error with the field.
- **Remove Torrents** — identify the torrent by name or the selection by count. State the effect explicitly: “Downloaded files will be kept.” Buttons are Cancel and Remove. Focus Cancel initially. Give Remove `--error` text.
- **Settings** — use compact labeled rows with native inputs. Appearance offers System, Light, Dark. Align labels left and controls right. Cancel discards edits, Save applies them.
- **Context menu** — right-click preserves a selected group. On an unselected row it selects that row first. Show Pause, Resume, a separator, and Remove. Use `28px` items, show disabled actions, and clamp the menu to the viewport.
- **Drag and drop** — for a supported file drag, outline the table viewport with a `2px` dashed `--accent` border inset `8px`. Center “Drop .torrent files to add” on a solid `--panel` backing. Clear on drop, exit, or cancellation.

## Keyboard and focus

- Tab moves through enabled toolbar controls, sortable headers, then the table body as one stop. Use a `2px` `--accent` focus-visible outline, inset on rows. Keep the focused row scrolled into view.
- Click selects one row. Cmd-click on macOS or Ctrl-click elsewhere toggles a row. Shift-click extends from the anchor. Up/Down select the adjacent row, Shift+Up/Down extends the range, and Cmd/Ctrl+A selects all when the body has focus.
- Expose the table as a labeled multiselect grid with `aria-selected` on rows and `aria-sort` on the active header. Keep keyboard focus on the same torrent through sorting and live updates.
- Shift+F10 opens the focused row’s menu. Up/Down moves among enabled items, Enter activates, and Escape dismisses. Modal sheets trap Tab, Escape cancels, and dismissal restores focus to the invoking control or nearest surviving row.

## Amendments

Adopt the spec above with these changes:
- Row height 26px (denser than 32), header 26px, toolbar 40px, status bar 22px. Table/control text 13px/18px.
- Empty state: quiet centered line "Drop a .torrent file or magnet link here" plus one "Add File…" button. Nothing else.
- Remove sheet: include the "Also delete downloaded files" checkbox (unchecked by default); the effect sentence follows the checkbox.
- Toolbar adds, after Add Magnet: Create Torrent (lucide `file-archive` or `package-plus`). Name search (160px, placeholder "Filter", ⌘F focuses it): now in the filter bar, see "Filter bar and Labels column".
- Detail pane: a bottom split pane under the table (resizable via a 4px hairline drag handle, default 220px, collapsible with ⌘I / a toolbar toggle `panel-bottom`), showing the single selected torrent, with compact tabs (text tabs, underline accent on active, no pills): General, Speed, Files, Trackers, Peers. Multi/no selection: quiet centered "Select a torrent".
- Dense key/value grid in General: two columns of label (muted, right-aligned 12px) / value (13px, selectable text, tabular-nums).
- Settings sheet becomes 560px with a left-hand section list (General, Connection, Bandwidth, Advanced) like macOS preferences, not tabs-as-pills.
- Disabled features that the engine does not support yet are shown as disabled controls with a one-line muted note "Not supported by the engine yet" — not hidden.

## M4 controls (amendment, binding)

Goal: every engine feature that nt-api already exposes gets a real control; remove its "Not supported by the engine yet" stub. Same tokens, density and components as above; no new visual language, no new colours, no cards, no badges, no emoji. Every action works on the selection where it makes sense, and reports failure through the existing toast (engine error text).

### Context menu (and the same actions in a menu-bar "Torrent" menu if one exists)
Order: Pause, Resume | Show in Finder, Copy Magnet Link, Save .torrent… | Recheck, Force Reannounce, Move Storage…, Set Limits… | Queue ▸ (Move Up, Move Down, Move to Top, Move to Bottom; separator; Auto-managed ✓ toggle) | Sequential Download ✓ toggle | Seeding Goals…, Labels… | Remove…
- Recheck: multi-select; no confirm sheet (non-destructive); disabled for torrents without metadata.
- Force Reannounce: multi-select; disabled when paused.
- Move Storage…: single or multi. Opens the system folder picker directly (no sheet), default = current save path. On pick, issue MoveStorage per torrent. While moving the State column shows "Moving" with the --checking dot (use the engine state; if the engine has no Moving state, show the toast "Moving <name>…" and refresh). A second move on a busy torrent shows the engine's Busy error as toast.
- Queue ▸ and Auto-managed: Queue items disabled unless the torrent is auto-managed. Toggle items use a leading 16px check icon column (all items reserve it so labels align).
- Sequential Download: checkmark toggle, single or multi (mixed state shows a dash).

### Set Limits… sheet (400px)
Title "Limits" (single: torrent name as subtitle in --muted 12px; multi: "N torrents"). Two rows: "Download limit" and "Upload limit", each a number field (KiB/s, 96px, right-aligned, tabular) followed by a "No limit" checkbox. Checked = field disabled and limit None. 0 is allowed and means "stopped" (show muted note under the row when 0: "Transfer in this direction is stopped."). Cancel / Save. Prefill from current per-torrent limits if the engine exposes them, else "No limit" checked.

### Seeding Goals… sheet (400px)
Rows: "Stop at ratio" checkbox + number (step 0.1, 2 decimals → ratio_milli); "Stop after seeding for" checkbox + number + select (minutes/hours/days → seed_time_secs). Footer note in --muted: "When a goal is reached the torrent is paused." Plus a choice "Use the default goals" radio vs "Custom" radio (the default comes from Settings > Bandwidth > Seeding). Cancel / Save.

### Settings
- Connection: "Local peer discovery" becomes a live checkbox wired to the engine setting (applies after restart like its neighbours). Add "Create symlinks from torrents (BEP 47)" checkbox under Advanced, default off, note "Only for torrents you trust; never overwrites files."
- Bandwidth (live, no restart): a "Speed limits" group with "Download limit" / "Upload limit" rows exactly like the Limits sheet (global scope). Then an "Alternative speed limits" group (shared with the web Settings, `ui/speed-limits.js`): "Download limit" / "Upload limit" number fields in KiB/s (0 stops that direction, no "No limit" choice), a "Schedule alternative speed limits" checkbox that reveals From / To time fields (`<input type=time>`, HH:MM; a window whose To is at or before From crosses midnight) and Mon–Sun checkboxes (shown Monday first, stored as the Sunday = 1 … Saturday = 64 mask), and the note "Uses the host computer's local time.". Save rejects an enabled schedule with no day or an invalid time. Save sends `set_settings` with the sheet's baseline, and `manual_alt_enabled` stays as in the baseline: the sheet never writes the mode. Then a "Queue" group: Active downloads, Active seeds, Active checking, Total active (number fields, muted note "0 disables that kind of slot"). Then a "Seeding" group: default ratio / seed time, same controls as the Seeding Goals sheet.
- Advanced: "Preallocation" select: Sparse (default), Full, None; note "How space is reserved for new downloads."
- Remote access: offer enable, port, LAN access, username, password, and allowed download
  directories. Default to off, loopback only, port 9092, and username `admin`. Indicate a saved
  password without displaying it. Show the listener status, URLs when running, and any startup
  error. An empty allowed-directory list uses the download directory. See [Web UI](../../docs/WEBUI.md#desktop-remote-access).
- Add Torrent / Add Magnet sheets: preallocation comes from Settings.
- Settings → Labels manages label names and optional final download folders. Desktop IPC
  stores `label_definitions` in `settings.json` through the usual settings editor. Changes
  take effect on the next add without restarting the engine or watch folder task.
- Add sheets for single files, batches, links and magnets offer labels. In automatic mode
  the first label with a folder supplies the final directory, then the general download
  folder serves as the fallback. Picking a folder switches to manual mode and preserves
  the choice across label edits. “Use label default” returns to automatic mode. A held
  magnet fixes the destination when it is first added. Existing torrents keep their
  paths when labels change. The desktop's built-in remote UI exposes definitions
  read-only within its allowed roots.
- UI (shared `ui/`, logic in `ui/label-defaults.js`): each Settings → Labels row has a name,
  an optional folder (native picker on the desktop, text field with suggestions on the web),
  Clear folder and Remove; a last row adds a label. The list is read-only when the host
  reports `label_definitions_editable: false`. Add sheets show a label field (chips, suggestions
  from defined and used labels). The folder field mirrors the label default; the add omits
  `savePath` in automatic mode and sends it only after a manual choice. Clearing the folder
  field or pressing “Use label default” goes back to automatic. A held magnet shows its labels
  and folder read-only.

### Alternative speed IPC and events

`get_settings` returns the persisted `alternative_limits` object with integer
`download_kib` and `upload_kib` fields. Defaults are 49 KiB/s, the nearest whole
KiB/s to 50 kB/s. Zero stops the direction. It also returns `manual_alt_enabled`
(default `false`) and `speed_schedule` with `enabled` (boolean, default `false`),
`begin_minute` and `end_minute` (local minutes from midnight, 0–1439, defaults 540
and 1020), and `days` (0–127, default 127, Sunday in bit 0 through Saturday in bit 6).
A nonzero day mask is required when the schedule is enabled.

`get_settings.speed_status` is the current mode and uses the same payload as the
Tauri `speed-mode` event. Both contain three booleans.

```json
{"enabled":true,"scheduled":true,"overridden":false}
```

`enabled` is the effective alternative mode, `scheduled` is whether the schedule is
enabled, and `overridden` indicates a temporary manual override. Listen for
`speed-mode` and obtain the initial state from `get_settings`. The app emits the event
on status changes independently of snapshots and updates the tray check mark with
the same information.

Invoke `set_alt_speed_enabled` with `{"enabled": true}` (or `false`). It returns the
same speed status on success and a string error on failure. The tray uses the same
backend operation. Use `set_settings` with the original baseline and the edited settings
for rate and schedule edits. Keep `manual_alt_enabled` equal to its baseline unless
the user explicitly changes the mode, so a sheet opened before a tray or remote
switch preserves the newer state. A scheduled manual override lasts until the next
scheduled mode change. The window uses the desktop host's local time.

The engine starts with the effective global pair (`EngineSettings::initial_global_limits`):
the alternative limits when an enabled schedule is active at launch, or when the saved
manual mode is on and no schedule is enabled. If the time zone cannot be read at launch,
the saved manual mode decides. The first scheduler pass then sends no `SetLimits` unless
the effective pair has changed since.

### Alternative speed toggle
A button in the status bar, outside the re-rendered `status-items`. It is hidden until the host reports a mode. Text "Alt speed on" or "Alt speed off", `aria-pressed`, a title that mentions an active schedule or override, an accent fill and the standard focus ring when on, and a 32px touch target on coarse pointers. Click or Enter/Space calls `set_alt_speed_enabled`; it is disabled while saving, shows the requested state meanwhile, and goes back to the confirmed state with an error toast on failure. It follows the `speed-mode` event (initial state from `get_settings.speed_status`), so tray and remote changes show at once.

### Detail pane
- Files tab: a paged folder browser, so torrents of any size stay responsive. A breadcrumb (torrent name / folder / …, plus an "Up" button) sits above the grid; the grid shows one page (at most 100 entries) of the current folder, with Previous / Next below when there is more than one page. Folders come first in metainfo order and show their name with a folder icon, total size, and file count (no progress); a "Set priority…" select applies Skip, Low, Normal or High to every file under the folder, on every page and in every subfolder (one `set_folder_priority` command). Files keep the Name, Size, Progress (88px: 4px bar + percent, same style as the main table) and Priority (live select: Skip, Low, Normal, High) columns, the warning flag icon for suspicious names, and Skipped files in --muted. Rows are multi-selectable within the visible page (click / Cmd-click / Shift-click like the main table); a right-click menu offers High, Normal, Low, Skip for the selected rows (files: one SetFilePriorities call; a selected folder: its own whole-folder command) and Open for a single finished file (desktop). Keyboard: arrows/Home/End move, Enter or double-click opens a folder (or the file), Backspace or a breadcrumb goes up and puts the focus back on the folder just left. Loading, empty ("No files"), "Waiting for metadata" and error states (with Retry) replace the grid. On phones breadcrumb and pager buttons are 44px high.
- Trackers tab: a dense grid: URL (rest, ellipsis), Tier (48px), Status (96px: Working / Updating / Error / Not contacted, small dot with state tokens seeding/checking/error/paused), Seeds (64px), Peers (64px), Downloaded (88px), Next announce (96px, compact duration), last_error as a second line in --error 12px only when present. Web seeds keep their own group below. Above the grid on the right: a text button "Reannounce".
- Peers tab: the peer list from TorrentDetail.peers: Address (rest), Client (140px), Flags (72px, letters with a tooltip legend: D downloading from, U uploading to, O optimistic, S snubbed, E encrypted, H holepunched, I incoming, µ uTP), Progress (88px bar+%), Down (88px), Up (88px), Source (72px). Default sort Down desc, sortable headers like the main table, rows keyed by address so selection/scroll survive refresh. The previous counters become one muted summary line above the grid ("64 connected · 12 connecting · 230 known · 18 encrypted · 40 uTP").
  The summary's `known` counter includes each retained, non-dead peer address once, including
  active addresses and addresses waiting for retry. The summary tooltip explains the count.
  Older backends without the count show `— known`. The peer table shows `No peers connected`
  when it has no rows, even while known addresses wait for retry.
- General tab: add "Download limit", "Upload limit", "Seeding goals", "Queue position", "Auto-managed", "Sequential" rows (values or "—"), and "Symlinks" (created/skipped/errors) only when the torrent has link entries.
- Above the General grid, show a 14px piece map with at most one bin per pixel. Any downloading piece gives a bin the checking color. All-verified bins use the full accent and all-skipped bins use the paused color. Other bins tint the track by their verified fraction. Hover or use the arrow keys to inspect a bin's piece range and counts.
- Speed tab: 1-, 5-, and 30-minute download and upload graphs, defaulting to 5 minutes. Download has a filled area and upload has a line. Current, average, and peak rates sit to the right of the chart, or below it at phone widths. Averages are weighted by the duration of the available samples in the selected window. The 30-minute view uses ten-second averages and the one-second samples after the latest completed bucket.

### Polling
The detail pane requests the parts its visible tab needs. General requests the piece map at most every two seconds after metadata arrives. Speed fetches history on opening the tab, on range changes, and every ten seconds while visible. Between fetches it appends the current snapshot rates once per second, including the first transfer before history is available. If the web event stream drops, sampling resumes after a fresh snapshot and the open chart leaves a gap for the outage. On phones the range buttons are at least 44px high, with average and peak shown on separate lines. The other detail data refreshes once per second while its tab is visible. The Files tab does not use `get_detail`: it loads a folder page with `get_file_children` only on opening, navigating, paging and after an info-hash change (a "stale" reply reloads from the root), and its one-second poll sends `get_file_status` for the file rows on the visible page only (at most 100 indices). At most one request of each kind is in flight, and replies for a page the user has left or a torrent that is no longer selected are dropped.

### Acceptance
No remaining "Not supported by the engine yet" text for features the engine has; light and dark both checked; keyboard: every new menu item reachable, sheets trap focus, Escape cancels; no layout shift on refresh; screenshots of each new surface in light and dark attached to the PR.

## Implementation notes

- No build step: plain ES modules in `ui/`, Tauri `withGlobalTauri`. `main.js` owns the table, toolbar, menu, status bar and shortcuts; `sheets.js` the modal sheets; `detail.js` the detail pane (`detail-files.js` and `file-browser.js` the Files tab, `grid.js` the shared keyed grid).
- Table rows are keyed by torrent id and updated in place; selection, focus and scroll survive every one-second push.
- Lucide icons (ISC) are vendored in `icons.js` with the license note.
- Shortcuts: add file Cmd/Ctrl+O, add magnet Cmd/Ctrl+Shift+O or +U, create torrent +N, settings +comma, filter +F, details +I, select all +A, Space pause/resume, Delete or Cmd+Backspace remove.
- Features the engine lacks are shown disabled with "Not supported by the engine yet".
- Limits and seeding goals are read back from the engine (`TorrentDetail.limits`, `.seeding_goals`, `.symlinks`). The Limits sheet prefills from them in KiB/s. For several torrents it shows a direction's value only when all agree; otherwise the field is empty with a "Mixed" placeholder and that direction is left as it is unless the user edits it (the other direction is still saved).
- Seeding Goals: "Use the default goals" sends `ClearSeedingGoals` and shows the current defaults; the sheet preselects from each torrent's goal source. With mixed sources neither choice is selected and Save is disabled until one is chosen.
- General tab: "Seeding goals" reads "Ratio 2.00 · 7 days (default)" or "(custom)", or "None". "Symlinks" appears only when created, skipped or errors is non-zero.
- Untouched values keep their exact stored form. The Limits sheet shows a non-KiB limit rounded up (never 0 for a non-zero limit) and sends a direction only if the user touched it; the backend keeps the torrent's exact bytes for the rest. Likewise, untouched seeding goals keep their exact ratio and seconds, and a custom save keeps the torrent's action on reach.

## Desktop updates

Settings → General has **Check for updates automatically**, enabled by default, and **Check now**.
The desktop process reads the saved setting at 30 seconds after launch and every 24 hours
afterward. **Check now** works independently of the automatic setting and reports the result.
Network, signature and installation failures are logged at warn. The UI shows errors for
manual checks and updates offered by a manual check. A build with the placeholder public key
has update checks and controls disabled. The browser UI has no updater.

The non-modal notice offers **Install and restart** and **Later**. Later dismisses that version
for the running UI and a manual check can show it again. Linux installations without `APPIMAGE`
show the package-manager instruction. The macOS app, Linux AppImage, and Windows NSIS and MSI
installations can self-update.
The desktop app reads update manifests over HTTPS up to 256 KiB and downloads installers
over HTTPS up to 256 MiB. Tauri selects the release and verifies that the installer has a
valid minisign signature for the offered version before the app can cache or install it.
The UI starts the download on request and displays received bytes. Active downloads or magnet
metadata transfers require confirmation, including activity that starts during the update
download. On macOS and Linux, Tauri requests a restart after installation and runs the same
shutdown as tray Quit before relaunching. On Windows, the updater verifies and extracts the
installer, then runs that shutdown before launching it. Shutdown stops remote access, waits
for the engine's final checkpoints and teardown, and joins the log worker. If the Windows
handoff has started and the installer fails to launch, a native dialog asks the user to reopen
nerTorrent and the process exits with an error.

The bundled stable endpoint is GitHub Releases' `releases/latest/download/latest.json`. RC builds
override `plugins.updater.endpoints` with
`https://nertorrent.com/updates/beta.json` via `cargo tauri build --config`.
Custom packages can use HTTPS endpoints with Tauri's `{{target}}`, `{{arch}}`,
`{{current_version}}`, and `{{bundle_type}}` placeholders in the path or query. The app
reads the merged configuration and expands the placeholders before requesting the manifest.
Replace `REPLACE_WITH_UPDATER_PUBLIC_KEY` with the generated Tauri minisign public key to enable
checks. Local updater bundles use `bundle.createUpdaterArtifacts` and
`TAURI_SIGNING_PRIVATE_KEY`. The release pipeline sets `createUpdaterArtifacts` to false,
signs its updater artifacts separately with `--app-version`, and verifies them before publication.

## Desktop playback IPC

`get_app_info` returns `media_extensions: string[]` in lowercase, without the dot.
`get_settings` includes the read-only `player_path: string | null` for the persisted
player. Use the same extension list for the Files and torrent menus. When the torrent
has several playable files, open its Files tab. The Open action still requires a fully
downloaded file.

The playback commands use camelCase argument names. `generation` is the number from the
desktop snapshot. `id` and `index` are decimal strings, like `TorrentId` and `FileIndex`
elsewhere in IPC. `infoHash` carries the full hash from preparation or the file browser.
A hybrid uses `<v1>/<v2>`, with both lowercase hex digests.

| Command | Arguments | Result |
|---|---|---|
| `prepare_playback` | `{ generation, id, infoHash?, index? }` | `{ generation, id, infoHash, count, candidate, resumeRequired, playerConfigured }`. With no index, searches all metainfo. With an index, requires that file to be playable. Both optional arguments accept `null`. |
| `play_file` | `{ generation, id, infoHash, index, confirmed, unskip, resumeConfirmed }` | The initial `PlaybackStatus` after launching the configured player. All three confirmations are booleans. |
| `stop_playback` | `{ streamId }` | `null`. A well-formed ID for a stream already gone is a successful no-op. |
| `get_playbacks` | `{}` | `{ revision, playbacks: PlaybackStatus[] }` for active streams, sorted by revision. |
| `choose_player` | `{}` | Opens native player selection. A selection returns `{ selectionId: string, playerPath: string }` as a draft. Cancel returns both fields as `null`. |
| `choose_player` | `{ selectionId }` | Saves the one-time draft, returning `{ selectionId: null, playerPath: string }`. A new pick or reset discards the previous draft. |
| `choose_player` | `{ reset: true }` | Clears the saved player and any draft, returning both fields as `null`. |

`candidate` is `null` for counts of zero or several. For a single match it is
`{ index, length, extension, visibleFilePath, contentReason, skipped }`. `length`
is a decimal byte count. `contentReason` is a snake_case content finding or `null`.
The visible path marks invisible and directional characters. Pad entries, symlinks,
zero-length files and unsupported final extensions are ineligible. A skipped file is
still a candidate. Confirm it with `unskip: true` to set just that index to Normal and
wait for the selection to apply. Use `confirmed: true` for a flagged file after showing
the finding and visible path, and `resumeConfirmed: true` when `resumeRequired` is true.
The backend rechecks each condition in `play_file`. The first accepted GET that needs
to resume the torrent consumes resume consent. A HEAD leaves consent and the torrent
state untouched.

An application error rejects IPC with `{ code: string, message: string }`. Tauri also
rejects malformed command envelopes. Handle these codes when continuing the Play flow.

| Codes | Meaning |
|---|---|
| `player_required`, `invalid_player` | Pick a player or replace the saved player. |
| `content_confirmation_required`, `unskip_confirmation_required`, `resume_confirmation_required` | Prepare the file again and prompt for the current condition. |
| `stale_generation`, `invalid_file`, `torrent_not_found` | Refresh the torrent and file list. |
| `invalid_arguments`, `invalid_selection` | The request fields, stream ID or one-time player selection are invalid. |
| `picker_busy`, `settings_write` | The picker already has an operation in progress or settings could not be saved. |
| `busy`, `unavailable`, `stream_limit`, `listener`, `player_launch`, `canceled` | The app could not start or complete Play. The stream limit is four. |
| `piece_timeout`, `invalid_range`, `skipped`, `paused`, `superseded`, `queued`, `no_metadata`, `storage_unavailable`, `stopped`, `engine_stopped`, `read_failed` | An HTTP reader could not make progress or complete the request. |

### Playback state and events

`playback-status` emits a `PlaybackStatus` with
`{ generation, id, infoHash, index, streamId, revision, active, status, error? }`.
`streamId` is an opaque decimal string scoped to the app process. `revision` is a
monotonically increasing number shared by playback events and `get_playbacks`.
Subscribe before reading `get_playbacks`. Apply its snapshot, then replay any buffered
events with a revision above the snapshot's. Compare subsequent statuses against the
latest revision for that stream, including its terminal status. An event can arrive
before the Play command returns. Match the engine generation and stream ID when applying
the initial status.

| `status` | Meaning |
|---|---|
| `starting_player` | The token is registered and the player is starting or connecting. |
| `buffering` | A verified chunk has been pending for a second. |
| `waiting_for_download_slot` | A chunk is pending while the engine reports the torrent as queued. |
| `streaming` | The HTTP request is delivering verified bytes. The external player owns the playback position. |
| `error` | `error` contains the code and message. With `active: true`, the token can still serve another request. A failed launch sends `active: false`. |
| `stopped` | The token was revoked. Remove the matching stream from the status view. `active` is false. |

A new GET or seek can change the active stream's status. Some players treat a first-byte
`503` as fatal. Retry should run the Play flow again and start the player with a fresh
stream. Closing a player connection leaves the stream available for subsequent seeks.

The picker starts from the saved player. On first use, a native dialog defaults to a
detected VLC, IINA or mpv installation at a standard path when one is available. The
user can confirm it or browse for a different app. The pending path stays in Rust
until the one-time save.
The launcher passes the URL as one argument to the selected absolute executable on
Windows and Linux, or to `/usr/bin/open -a <app> -- <url>` on macOS. The URL stays in Rust
and in the external player, which may retain it in its own history.

The desktop IPC and Remote Access both send user Pause through the same per-torrent
queue as GET opens and seeks. If an open has already started, it finishes the
ordered open/seek step first. Pause then revokes the token and cancels its GETs,
sends the engine Pause, and replies. The engine sees the Pause as newer even if a
seek's deferred resume reaches it later. Play again after a manual Pause. Stop
revokes playback and leaves the torrent running. Successful removal, a new Play
for the torrent, engine replacement, app shutdown and expiry also revoke the token.

### Play UI (shared `ui/`, `caps.playback`)

`caps.playback` is true for the Tauri transport and always false for the HTTP transport, also after
the server's capabilities are merged, so the web UI never mounts Play, Stop, the status strip or the
Player settings. `ui/playback.js` owns the state:

- **Entry points:** the Files menu has **Play** on a single file whose last extension is in
  `get_app_info().media_extensions` (also while partial; the backend rechecks). It sits above **Open**,
  which keeps its finished-file rule, and Open, Enter and double-click never start playback. The torrent
  menu **Play** calls `prepare_playback` without an index: one candidate plays, several open the Files
  tab and toast, none shows "No audio or video files to play".
- **Flow:** `prepare_playback` (with `generation` from the latest snapshot), then in order: choose a
  player when `playerConfigured` is false (a sheet, then `choose_player` and the one-time
  `selectionId`), "Download and play?" for a skipped file (`unskip`), the suspicious-file confirmation
  from `contentReason` and `visibleFilePath` (`confirmed`), "Resume and play?" when `resumeRequired`
  (`resumeConfirmed`). Cancel at any step stops the flow. The `*_confirmation_required` codes prepare
  again; `player_required` and `invalid_player` ask for a player once; other errors are toasts.
  A newer Play supersedes a flow still waiting for an answer.
- **Status strip** (`#playback-strip`, `role="status"`): shows the stream with the highest revision as
  Starting player…, Buffering…, Waiting for download slot…, Streaming, or "Playback failed: message"
  with **Retry** (runs the Play flow again from the status's torrent and file, for a fresh stream) and
  **Stop** (`stop_playback`). Events apply only when their revision is higher than the last one seen for
  the stream (stopped streams keep a tombstone), and events from an older engine generation are dropped;
  a newer generation from a snapshot clears older streams. A manual Pause emits `stopped` (the strip hides);
  an error with code `paused`, `superseded` or `canceled` shows "Playback stopped. Press Play to continue."
  without the failure styling, and a newer stream of the same torrent replaces an older failed one. On load it subscribes first, reads
  `get_playbacks`, and replays buffered events newer than the snapshot revision.
- **Settings → Player:** shows `player_path` with **Choose…** and **Reset**; both act at once through
  `choose_player` and never through `set_settings`.

## Name

The app is called **nerTorrent** (`productName`, window title, tray tooltip, UI text; `nerTorrent.app`
on macOS). The bundle identifier stays `io.github.attilanemeth.nertorrent`, so settings, logs and the
engine state of earlier builds are found again, and the executable stays `nertorrent`.
`tauri.linux.conf.json` keeps `productName` lowercase on Linux: the Tauri Debian bundler derives the
package name from it (kebab case would turn `nerTorrent` into `ner-torrent`), and the APT package and
the AppImage are published as `nertorrent`.
