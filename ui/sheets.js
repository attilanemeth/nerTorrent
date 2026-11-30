// Modal sheets: add torrent, add magnet, remove, create torrent, limits, seeding goals, labels, settings.

import { applyTheme, ctx, dialog, errText, invoke, listen, transport, uploadTorrent } from './api.js';
import { addLabels, labelChips, planLabelEdits } from './filter.js';
import { icon } from './icons.js';
import { NO_TLS_HINT, addDir, buildPayload, canEnable, draftFromState, enableHint, isDirty, parsePort, removeDir, statusOf, validate } from './remote.js';
import { basename, dirname, fmtBytes, fmtGoals, h, seedTimeParts, toast } from './util.js';
import { goalsFromSession, goalsToSession, loadWebSettings, pathChoices, readAppearance, rememberPath, saveAppearance } from './webprefs.js';

const root = document.getElementById('sheet-root');
const app = document.getElementById('app');
const stack = [];

const FOCUSABLE = 'button:not(:disabled), input:not(:disabled), select:not(:disabled), textarea:not(:disabled), [tabindex]:not([tabindex="-1"])';

export function sheetOpen() {
  return stack.length > 0;
}

/**
 * Opens a modal sheet. `buttons` is [{label, kind, action(ctl)}]; the last one with kind
 * 'primary' (or 'danger') is the default for Enter. Returns a controller.
 */
export function openSheet({ title, subtitle, width = '', body, buttons, focus, onCancel, message }) {
  const invoker = document.activeElement;
  const scrim = h('div', { class: 'scrim' });
  const msg = h('span', { class: 'msg' }, message ?? '');
  const foot = h('div', { class: 'sheet-foot' });
  const titleId = `sheet-title-${stack.length}`;
  const sheet = h('div', { class: `sheet ${width}`, role: 'dialog', 'aria-modal': 'true', 'aria-labelledby': titleId },
    h('h2', { id: titleId }, title), subtitle ? h('p', { class: 'sub', title: subtitle }, subtitle) : null,
    h('div', { class: 'sheet-body' }, body), foot);
  scrim.append(sheet);
  const ctl = {
    el: sheet, busy: false, msg,
    close() {
      const i = stack.indexOf(ctl);
      if (i >= 0) stack.splice(i, 1);
      scrim.remove();
      if (!stack.length) { app.inert = false; }
      if (invoker && document.contains(invoker) && !invoker.disabled) invoker.focus();
      else document.getElementById('viewport').focus();
    },
    setButtons(list) {
      foot.replaceChildren(msg);
      ctl.defaultBtn = null;
      for (const b of list) {
        const el = h('button', { class: `btn ${b.kind ?? ''}`, type: 'button', onclick: () => b.action(ctl, el) }, b.label);
        el.disabled = !!b.disabled;
        if (b.kind === 'primary' || b.kind === 'danger') ctl.defaultBtn = el;
        foot.append(el);
      }
    },
    cancel() {
      if (ctl.busy) return;
      if (onCancel) onCancel(ctl); else ctl.close();
    },
    setMessage(t) { msg.textContent = t; },
  };
  ctl.setButtons(buttons);
  scrim.addEventListener('mousedown', (e) => { if (e.target === scrim) ctl.cancel(); });
  scrim.addEventListener('keydown', (e) => {
    if (e.key === 'Escape') { e.preventDefault(); e.stopPropagation(); ctl.cancel(); return; }
    if (e.key === 'Enter' && !e.isComposing && ctl.defaultBtn && !ctl.defaultBtn.disabled) {
      const t = e.target;
      if (!(t instanceof HTMLTextAreaElement) && !(t instanceof HTMLButtonElement) && !(t instanceof HTMLSelectElement)) {
        e.preventDefault();
        // Commit the focused field first: blur fires its `change`, which updates drafts.
        if (t instanceof HTMLInputElement) { t.blur(); t.focus(); }
        ctl.defaultBtn.click();
      }
    }
    if (e.key === 'Tab') {
      const els = [...sheet.querySelectorAll(FOCUSABLE)].filter((x) => x.offsetParent !== null);
      if (!els.length) return;
      const first = els[0], last = els[els.length - 1];
      if (e.shiftKey && document.activeElement === first) { e.preventDefault(); last.focus(); }
      else if (!e.shiftKey && document.activeElement === last) { e.preventDefault(); first.focus(); }
    }
  });
  stack.push(ctl);
  app.inert = true;
  root.append(scrim);
  const f = typeof focus === 'string' ? sheet.querySelector(focus) : focus;
  (f ?? sheet.querySelector(FOCUSABLE))?.focus();
  return ctl;
}

let listSeq = 0;

/** Browsers cannot list server folders: a text field with a datalist of known paths instead. */
function folderField(initial, label = 'Save to') {
  const input = h('input', { class: `field${ctx.caps.nativeDialogs ? ' ro' : ''}`, readOnly: ctx.caps.nativeDialogs, value: initial, 'aria-label': label });
  let choices = null;
  if (!ctx.caps.nativeDialogs) {
    const id = `paths-${++listSeq}`;
    input.setAttribute('list', id);
    input.setAttribute('autocomplete', 'off');
    input.spellcheck = false;
    choices = h('datalist', { id }, pathChoices(ctx.settings, [...ctx.rowPaths]).map((p) => h('option', { value: p })));
  }
  const browse = h('button', {
    class: 'btn', type: 'button', hidden: !ctx.caps.nativeDialogs,
    onclick: async () => {
      const p = await dialog.open({ directory: true, defaultPath: input.value || undefined, title: label });
      if (typeof p === 'string') input.value = p;
    },
  }, 'Browse…');
  return { input, node: h('div', { class: 'fld' }, h('label', {}, label), h('div', { class: 'hrow' }, input, browse, choices)) };
}

const nameOf = (item) => (typeof item === 'string' ? item : item.name);

function checkbox(label, checked = false) {
  const input = h('input', { type: 'checkbox', checked });
  return { input, node: h('label', { class: 'chk' }, input, h('span', {}, label)) };
}

/**
 * Add one or more .torrent files. An item is a local path (desktop: the engine reads it) or a
 * File (browser: it is uploaded).
 */
export function addFilesSheet(initialPaths, onAdded) {
  let paths = [...initialPaths];
  const folder = folderField(ctx.settings.download_dir);
  const paused = checkbox('Start paused', ctx.settings.start_paused);
  const list = h('ul', { class: 'list' });
  const error = h('div', { class: 'err-text', role: 'alert', hidden: true });
  const renderList = () => {
    list.replaceChildren(...paths.slice(0, 4).map((p) => h('li', { title: nameOf(p) }, basename(nameOf(p)))),
      paths.length > 4 ? h('li', {}, `and ${paths.length - 4} more`) : null);
  };
  renderList();
  const ctl = openSheet({
    title: paths.length === 1 ? 'Add Torrent' : `Add ${paths.length} Torrents`,
    body: [list, folder.node, paused.node, error],
    buttons: [],
    focus: '.btn.primary',
  });
  ctl.setButtons([
    { label: 'Cancel', action: () => ctl.close() },
    {
      label: 'Add', kind: 'primary',
      action: async () => {
        const failures = [];
        const remaining = [];
        for (const p of paths) {
          try {
            if (typeof p === 'string') await invoke('add_torrent_file', { path: p, savePath: folder.input.value, paused: paused.input.checked });
            else { await uploadTorrent(p, { savePath: folder.input.value, paused: paused.input.checked }); rememberPath(folder.input.value); }
          } catch (e) { failures.push(`${basename(nameOf(p))}: ${errText(e)}`); remaining.push(p); }
        }
        onAdded?.();
        if (!failures.length) { ctl.close(); return; }
        paths = remaining;
        renderList();
        error.hidden = false;
        error.textContent = failures.join('\n');
        error.style.whiteSpace = 'pre-wrap';
      },
    },
  ]);
  ctl.el.querySelector('.btn.primary').focus();
}

/** Add a magnet link, optionally prefilled. */
export function addMagnetSheet(prefill = '') {
  const input = h('input', { class: 'field', id: 'magnet-input', value: prefill, spellcheck: false, autocomplete: 'off', placeholder: 'magnet:?xt=urn:btih:…' });
  const error = h('div', { class: 'err-text', id: 'magnet-error', role: 'alert', hidden: true });
  const folder = folderField(ctx.settings.download_dir);
  const paused = checkbox('Start paused', ctx.settings.start_paused);
  input.setAttribute('aria-describedby', 'magnet-error');
  const ctl = openSheet({
    title: 'Add Magnet Link',
    body: [h('div', { class: 'fld' }, h('label', { for: 'magnet-input' }, 'Magnet link'), input, error), folder.node, paused.node],
    buttons: [],
    focus: input,
  });
  ctl.setButtons([
    { label: 'Cancel', action: () => ctl.close() },
    {
      label: 'Add', kind: 'primary',
      action: async () => {
        error.hidden = true; input.removeAttribute('aria-invalid');
        try {
          await invoke('add_magnet', { uri: input.value.trim(), savePath: folder.input.value, paused: paused.input.checked });
          if (!ctx.caps.nativeDialogs) rememberPath(folder.input.value);
          ctl.close();
        } catch (e) {
          error.textContent = errText(e); error.hidden = false;
          input.setAttribute('aria-invalid', 'true'); input.focus();
        }
      },
    },
  ]);
  input.select();
}

/** Confirm removal of the given rows. */
export function removeSheet(rows, onDone) {
  const what = rows.length === 1 ? rows[0].name : `${rows.length} torrents`;
  const del = checkbox('Also delete downloaded files');
  const effect = h('p', { class: 'muted' }, 'Downloaded files will be kept.');
  del.input.addEventListener('change', () => {
    effect.textContent = del.input.checked ? 'Downloaded files will be deleted from disk. This cannot be undone.' : 'Downloaded files will be kept.';
  });
  const ctl = openSheet({
    title: 'Remove Torrents',
    body: [h('p', {}, rows.length === 1 ? `Remove “${what}”?` : `Remove ${what}?`), del.node, effect],
    buttons: [],
    focus: null,
  });
  ctl.setButtons([
    { label: 'Cancel', action: () => ctl.close() },
    {
      label: 'Remove', kind: 'danger',
      action: async () => {
        try {
          await invoke('remove', { ids: rows.map((r) => r.id), deleteFiles: del.input.checked });
          ctl.close(); onDone?.();
        } catch (e) { toast(errText(e), true); ctl.close(); onDone?.(); }
      },
    },
  ]);
  ctl.el.querySelector('.sheet-foot .btn').focus();
}

/**
 * Edit the labels of the selected torrents. `known` lists every label in use (suggestions).
 *
 * Multi-selection edits a delta: the sheet shows the union of the torrents' labels, a label only
 * some of them have is shown muted with a count ("tv (2 of 3)"). Removing a chip removes that
 * label from every selected torrent, adding one adds it to every selected torrent; labels left
 * untouched stay as they are on each torrent (a partial label stays partial). Save issues one
 * set_labels call per group of torrents that end up with identical labels (planLabelEdits).
 */
export function labelsSheet(rows, known, onDone) {
  let added = [];
  let removed = [];
  const listId = 'labels-known';
  const chips = h('div', { class: 'chips', role: 'list', 'aria-label': 'Labels' });
  const datalist = h('datalist', { id: listId });
  const input = h('input', { class: 'field', 'aria-label': 'Add label', placeholder: 'Add a label', maxLength: 128, autocomplete: 'off', spellcheck: false });
  input.setAttribute('list', listId);
  const error = h('div', { class: 'err-text', role: 'alert', hidden: true });
  const render = () => {
    const view = labelChips(rows, added, removed);
    chips.replaceChildren(...(view.length ? view.map((c) => {
      const text = c.partial ? `${c.label} (${c.count} of ${c.total})` : c.label;
      return h('span', { class: 'chip', role: 'listitem' },
        h('span', { class: `chip-text${c.partial ? ' muted' : ''}`, title: text }, text),
        h('button', { class: 'chip-x', type: 'button', 'aria-label': `Remove ${c.label}`, html: icon('x', 'sm'),
          onclick: () => {
            const k = c.label.toLowerCase();
            added = added.filter((x) => x.toLowerCase() !== k);
            removed = [...removed, c.label];
            render(); input.focus();
          } }));
    }) : [h('span', { class: 'muted' }, 'No labels')]));
    const have = new Set(view.filter((c) => !c.partial).map((c) => c.label.toLowerCase()));
    datalist.replaceChildren(...known.filter((l) => !have.has(l.toLowerCase())).map((l) => h('option', { value: l })));
  };
  const commit = () => {
    if (!input.value.trim()) return false;
    const typed = addLabels([], input.value);
    const gone = new Set(typed.map((l) => l.toLowerCase()));
    removed = removed.filter((l) => !gone.has(l.toLowerCase()));
    added = addLabels(added, typed.join(','));
    input.value = '';
    render();
    return true;
  };
  // Enter adds the typed label; on an empty field it falls through to the default button (Save).
  input.addEventListener('keydown', (e) => { if (e.key === 'Enter' && !e.isComposing && commit()) { e.preventDefault(); e.stopPropagation(); } });
  render();
  const what = rows.length === 1 ? rows[0].name : `${rows.length} torrents`;
  const ctl = openSheet({
    title: 'Labels', subtitle: what, buttons: [], focus: input,
    body: [chips, h('div', { class: 'fld' }, h('label', {}, 'Add label'), input, datalist), error],
  });
  ctl.setButtons([
    { label: 'Cancel', action: () => ctl.close() },
    {
      label: 'Save', kind: 'primary',
      action: async (c, btn) => {
        commit();
        error.hidden = true;
        btn.disabled = true; ctl.busy = true;
        try {
          for (const g of planLabelEdits(rows, added, removed)) await invoke('set_labels', g);
          ctl.busy = false; ctl.close(); onDone?.();
        } catch (e) {
          ctl.busy = false; btn.disabled = false;
          error.textContent = errText(e); error.hidden = false;
        }
      },
    },
  ]);
}

const PIECE_SIZES = [16, 32, 64, 128, 256, 512, 1024, 2048, 4096, 8192, 16384];

/** Create a .torrent from a file or folder. */
export function createSheet(onCreated) {
  let source = '';
  const srcInput = h('input', { class: 'field ro', readOnly: true, 'aria-label': 'Source', placeholder: 'Choose a file or folder' });
  const outInput = h('input', { class: 'field ro', readOnly: true, 'aria-label': 'Save torrent as', placeholder: 'Choose where to save' });
  const setSource = (p) => {
    if (typeof p !== 'string') return;
    source = p; srcInput.value = p;
    outInput.value = `${dirname(p)}/${basename(p)}.torrent`;
    ctl.setButtons(idleButtons());
  };
  const format = h('select', { class: 'field', 'aria-label': 'Format' },
    h('option', { value: 'hybrid' }, 'Hybrid (v1 + v2)'), h('option', { value: 'v1' }, 'v1'), h('option', { value: 'v2' }, 'v2'));
  const piece = h('select', { class: 'field', 'aria-label': 'Piece size' },
    h('option', { value: '' }, 'Automatic'),
    ...PIECE_SIZES.map((k) => h('option', { value: String(k * 1024) }, fmtBytes(k * 1024))));
  const trackers = h('textarea', { class: 'field', rows: 3, spellcheck: false, 'aria-label': 'Trackers', placeholder: 'One tracker URL per line.\nA blank line starts a new tier.' });
  const seeds = h('textarea', { class: 'field', rows: 2, spellcheck: false, 'aria-label': 'Web seeds', placeholder: 'One web seed URL per line' });
  const comment = h('input', { class: 'field', 'aria-label': 'Comment' });
  const priv = checkbox('Private torrent (no DHT or peer exchange)');
  const seed = checkbox('Start seeding after creation', true);
  const error = h('div', { class: 'err-text', role: 'alert', hidden: true });
  const bar = h('i');
  bar.style.width = '0%';
  const pct = h('span', { class: 'pct num muted' }, '0%');
  const progress = h('div', { class: 'progressline', hidden: true }, h('div', { class: 'bar' }, bar), pct);
  const fields = [srcInput, outInput, format, piece, trackers, seeds, comment, priv.input, seed.input];

  const body = [
    h('div', { class: 'fld' }, h('label', {}, 'Source'), h('div', { class: 'hrow' }, srcInput,
      h('button', { class: 'btn', type: 'button', onclick: async () => setSource(await dialog.open({ directory: false, title: 'Choose a file' })) }, 'File…'),
      h('button', { class: 'btn', type: 'button', onclick: async () => setSource(await dialog.open({ directory: true, title: 'Choose a folder' })) }, 'Folder…'))),
    h('div', { class: 'hrow' },
      h('div', { class: 'fld grow' }, h('label', {}, 'Format'), format),
      h('div', { class: 'fld grow' }, h('label', {}, 'Piece size'), piece)),
    h('div', { class: 'fld' }, h('label', {}, 'Trackers'), trackers),
    h('div', { class: 'fld' }, h('label', {}, 'Web seeds'), seeds),
    h('div', { class: 'fld' }, h('label', {}, 'Comment'), comment),
    priv.node,
    h('div', { class: 'fld' }, h('label', {}, 'Save torrent as'), h('div', { class: 'hrow' }, outInput,
      h('button', {
        class: 'btn', type: 'button',
        onclick: async () => {
          const p = await dialog.save({ defaultPath: outInput.value || undefined, filters: [{ name: 'Torrent', extensions: ['torrent'] }] });
          if (typeof p === 'string') outInput.value = p;
        },
      }, 'Choose…'))),
    seed.node, progress, error,
  ];
  let unlisten = null;
  const finish = () => { unlisten?.(); unlisten = null; };
  const idleButtons = () => [
    { label: 'Cancel', action: () => { finish(); ctl.close(); } },
    {
      label: 'Create', kind: 'primary', disabled: !source,
      action: async () => {
        error.hidden = true;
        ctl.busy = true;
        for (const f of fields) f.disabled = true;
        progress.hidden = false;
        ctl.setButtons([{ label: 'Cancel', action: () => invoke('cancel_create') }]);
        unlisten = await listen('create-progress', (e) => {
          const { hashed, total } = e.payload;
          const p = total ? Math.floor((hashed / total) * 100) : 100;
          bar.style.width = `${p}%`; pct.textContent = `${p}%`;
        });
        const output = outInput.value;
        try {
          const made = await invoke('create_torrent_cmd', {
            req: {
              source, output, format: format.value, piece_size: piece.value ? Number(piece.value) : null,
              trackers: trackers.value, web_seeds: seeds.value, comment: comment.value,
              private: priv.input.checked, overwrite: true,
            },
          });
          finish();
          ctl.busy = false;
          if (seed.input.checked) {
            try {
              await invoke('add_torrent_file', { path: made.output, savePath: dirname(source), paused: false });
            } catch (e) { toast(`Created, but not added: ${errText(e)}`, true); }
          }
          ctl.close();
          toast(`Created ${basename(made.output)}`);
          onCreated?.();
        } catch (e) {
          finish();
          ctl.busy = false;
          for (const f of fields) f.disabled = false;
          progress.hidden = true;
          if (errText(e) !== 'cancelled') { error.textContent = errText(e); error.hidden = false; }
          ctl.setButtons(idleButtons());
        }
      },
    },
  ];
  const ctl = openSheet({ title: 'Create Torrent', width: 'w520', body, buttons: [], focus: null });
  ctl.setButtons(idleButtons());
  ctl.el.querySelector('.hrow .btn').focus();
}

// ---- Rate limits and seeding goals ----

const MAX_KIB = 100_000_000;
const intIn = (el, min, max, fallback) => {
  const v = Math.round(Number(el.value));
  return el.value.trim() === '' || !Number.isFinite(v) ? fallback : Math.min(max, Math.max(min, v));
};

/** Bytes per second as the KiB/s shown in a field; null (no limit) stays null. */
// Never shows 0 ("stopped") for a limit that is not 0.
const toKib = (bytes) => (bytes == null ? null : bytes === 0 ? 0 : Math.max(1, Math.ceil(bytes / 1024)));

/**
 * One rate limit: a KiB/s number field and a "No limit" checkbox. `kib` is null for no limit.
 * With `mixed` (the selected torrents disagree) the field is empty with a "Mixed" placeholder and
 * "No limit" unchecked (`'unknown'`: the limit could not be read, placeholder "—"). `value()`
 * reports `changed` only once the user touched the direction (and, when mixed, left a value),
 * so an untouched direction is never rewritten, and the exact stored bytes survive.
 * Returns the controls, a note shown while the limit is 0, and `value()` = { changed, kib };
 * `onChange(kib)` fires on every edit.
 */
function limitField(label, kib, mixed = false, onChange = null, unitName = 'KiB') {
  const dflt = kib ?? 1024;
  const input = h('input', { class: 'field num', type: 'number', min: 0, max: MAX_KIB, step: 1, value: mixed ? '' : dflt, placeholder: mixed ? (mixed === 'unknown' ? '—' : 'Mixed') : null, 'aria-label': `${label} in ${unitName} per second` });
  const none = h('input', { type: 'checkbox', checked: !mixed && kib == null });
  const note = h('div', { class: 'note0', hidden: true }, 'Transfer in this direction is stopped.');
  let touched = false;
  const blank = () => !none.checked && input.value.trim() === '';
  // Always read live from the input, so a pending (uncommitted) edit is never lost.
  const value = () => ({
    changed: touched && !(mixed && blank()),
    kib: none.checked ? null : intIn(input, 0, MAX_KIB, dflt),
  });
  const sync = () => {
    input.disabled = none.checked;
    note.hidden = blank() || none.checked || intIn(input, 0, MAX_KIB, dflt) !== 0;
  };
  const edited = () => { touched = true; sync(); onChange?.(value().kib); };
  input.addEventListener('input', edited);
  input.addEventListener('change', () => { if (!none.checked && !blank()) input.value = intIn(input, 0, MAX_KIB, dflt); sync(); onChange?.(value().kib); });
  none.addEventListener('change', edited);
  sync();
  return {
    controls: [input, h('span', { class: 'unit' }, `${unitName}/s`), h('label', { class: 'chk' }, none, h('span', {}, 'No limit'))],
    note,
    value,
  };
}

/** The current limits and goals of each torrent; null where the engine could not be asked. */
const loadSettings = (rows) => Promise.all(rows.map((r) => invoke('get_torrent_settings', { id: r.id }).catch(() => null)));

const SEED_UNITS = [['minutes', 60], ['hours', 3600], ['days', 86400]];

/**
 * The two seeding goals as checkbox + number rows. A goal the user did not touch keeps its exact
 * original value (a time that is not whole minutes, a ratio with more than 2 decimals).
 * `value()` also carries `action_on_reach` over from `goals`.
 */
function goalFields(goals, onChange) {
  const ratio = goals.ratio_milli != null ? goals.ratio_milli / 1000 : 1;
  const secs = goals.seed_time_secs;
  const [time0, , , mult0] = secs != null ? seedTimeParts(secs) : [1, '', '', 3600];
  let fieldsOff = false, ratioTouched = false, timeTouched = false;
  const ratioOn = h('input', { type: 'checkbox', checked: goals.ratio_milli != null });
  const ratioIn = h('input', { class: 'field num', type: 'number', min: 0, max: 1000, step: 0.1, value: ratio.toFixed(2), 'aria-label': 'Ratio' });
  const timeOn = h('input', { type: 'checkbox', checked: secs != null });
  const timeIn = h('input', { class: 'field num', type: 'number', min: 0, max: 100000, step: 1, value: time0, 'aria-label': 'Seeding time' });
  const unit = h('select', { class: 'field', 'aria-label': 'Time unit' },
    SEED_UNITS.map(([n, m]) => h('option', { value: m, selected: m === mult0 }, n)));
  const refresh = () => { ratioIn.disabled = !ratioOn.checked || fieldsOff; timeIn.disabled = !timeOn.checked || fieldsOff; unit.disabled = timeIn.disabled; };
  const value = () => {
    const r = Math.min(1000, Math.max(0, Number(ratioIn.value)));
    const ratioMilli = !ratioOn.checked ? null
      : !ratioTouched && goals.ratio_milli != null ? Math.min(goals.ratio_milli, 4294967295)
      : Number.isFinite(r) ? Math.round(r * 1000) : null;
    const timeSecs = !timeOn.checked ? null
      : !timeTouched && secs != null ? secs
      : intIn(timeIn, 0, 100000, 1) * Number(unit.value);
    return { ratio_milli: ratioMilli, seed_time_secs: timeSecs, action_on_reach: goals.action_on_reach ?? 'pause' };
  };
  const changed = () => { refresh(); onChange?.(value()); };
  ratioIn.addEventListener('change', () => { ratioTouched = true; ratioIn.value = (Number.isFinite(Number(ratioIn.value)) && ratioIn.value !== '' ? Math.min(1000, Math.max(0, Number(ratioIn.value))) : ratio).toFixed(2); changed(); });
  timeIn.addEventListener('change', () => { timeTouched = true; timeIn.value = intIn(timeIn, 0, 100000, 1); changed(); });
  ratioIn.addEventListener('input', () => { ratioTouched = true; });
  timeIn.addEventListener('input', () => { timeTouched = true; });
  ratioOn.addEventListener('change', () => { ratioTouched = true; changed(); });
  for (const el of [timeOn, unit]) el.addEventListener('change', () => { timeTouched = true; changed(); });
  refresh();
  const row = (...kids) => h('div', { class: 'grow2' }, ...kids);
  return {
    rows: [
      row(h('label', { class: 'chk' }, ratioOn, h('span', {}, 'Stop at ratio')), h('div', { class: 'gc' }, ratioIn)),
      row(h('label', { class: 'chk' }, timeOn, h('span', {}, 'Stop after seeding for')), h('div', { class: 'gc' }, timeIn, unit)),
    ],
    value,
    setOff(off) { fieldsOff = off; refresh(); },
  };
}

let opening = false; // a sheet's settings are loading: ignore a second open

/**
 * Per-torrent (rows) download and upload limits, prefilled from the engine. Only a direction the
 * user touched is written. When the selected torrents agree on a direction that value is shown; when they differ the field is empty ("Mixed")
 * and the direction is only written if the user changes it.
 */
export async function limitsSheet(rows, onDone) {
  if (opening || sheetOpen()) return;
  opening = true;
  let all;
  try { all = await loadSettings(rows); } finally { opening = false; }
  if (sheetOpen()) return;
  const failed = all.some((s) => !s);
  // The shared limit of a direction: { kib } when every torrent agrees (compared in bytes).
  const common = (key) => {
    const vals = all.map((s) => (s ? s.limits[key] : undefined));
    if (failed) return { kib: null, mixed: rows.length === 1 ? 'unknown' : true };
    return vals.every((v) => v === vals[0]) ? { kib: toKib(vals[0]) } : { kib: null, mixed: true };
  };
  const [d0, u0] = [common('download'), common('upload')];
  const down = limitField('Download limit', d0.kib, d0.mixed);
  const up = limitField('Upload limit', u0.kib, u0.mixed);
  const line = (label, f) => h('div', { class: 'limit' }, h('div', { class: 'lr' }, h('span', { class: 'ln' }, label), h('div', { class: 'lc' }, f.controls)), f.note);
  const ctl = openSheet({
    title: 'Limits',
    subtitle: rows.length === 1 ? rows[0].name : `${rows.length} torrents`,
    body: [line('Download limit', down), line('Upload limit', up), failed ? h('p', { class: 'muted small' }, rows.length === 1 ? "Couldn't read the current settings" : "Couldn't read the current settings of some torrents") : null],
    buttons: [],
    focus: null,
  });
  ctl.setButtons([
    { label: 'Cancel', action: () => ctl.close() },
    {
      label: 'Save', kind: 'primary',
      action: async () => {
        const [d, u] = [down.value(), up.value()];
        try {
          await invoke('set_torrent_limits', { ids: rows.map((r) => r.id), setDownload: d.changed, downloadKib: d.kib, setUpload: u.changed, uploadKib: u.kib });
        } catch (e) { toast(errText(e), true); }
        ctl.close(); onDone?.();
      },
    },
  ]);
  ctl.el.querySelector('input:not(:disabled)')?.focus();
}

const describeGoals = (g) => fmtGoals(g)?.replace('Ratio', 'ratio').replace(' · ', ', ') ?? 'no goals';

/**
 * Seeding goals of the given torrents: "Use the default goals" (clears the torrent's own goals,
 * so it follows Settings) or custom ones. Prefilled from each torrent's goals; with mixed sources
 * neither choice is selected and Save stays disabled until one is.
 */
export async function seedingGoalsSheet(rows, onDone) {
  if (opening || sheetOpen()) return;
  opening = true;
  let all;
  try { all = await loadSettings(rows); } finally { opening = false; }
  if (sheetOpen()) return;
  const defaults = ctx.settings.seeding ?? {};
  const views = all.map((s) => s?.seeding_goals);
  const failed = views.some((v) => !v);
  const sources = new Set(views.map((v) => v?.source));
  const initial = sources.size === 1 && !failed ? [...sources][0] : null; // 'inherited' | 'custom' | null
  // Fields start from the first custom view, else from what the torrents follow now (the
  // inherited goals, or the Settings defaults), so switching to Custom starts from real values.
  const first = views.find((v) => v?.source === 'custom') ?? views.find(Boolean)
    ?? { ratio_milli: defaults.ratio_milli ?? null, seed_time_secs: defaults.seed_time_secs ?? null };
  const goals = goalFields({ ratio_milli: first.ratio_milli ?? null, seed_time_secs: first.seed_time_secs ?? null, action_on_reach: first.action_on_reach });
  const sameGoals = views.every((v) => v && v.ratio_milli === views[0].ratio_milli && v.seed_time_secs === views[0].seed_time_secs && v.action_on_reach === views[0].action_on_reach);
  const radio = (value, label, extra) => {
    const input = h('input', { type: 'radio', name: 'goals-mode', value, checked: (initial === 'inherited' ? 'default' : initial === 'custom' ? 'custom' : null) === value });
    return { input, node: h('label', { class: 'chk top' }, input, h('span', {}, label, extra ? h('small', { class: 'muted block' }, extra) : null)) };
  };
  const dflt = radio('default', 'Use the default goals', `Currently ${describeGoals(defaults)}. Follows changes in Settings.`);
  const custom = radio('custom', 'Custom');
  const mode = () => (custom.input.checked ? 'custom' : dflt.input.checked ? 'default' : null);
  let save;
  const sync = () => { goals.setOff(mode() !== 'custom'); if (save) save.disabled = mode() === null; };
  for (const r of [dflt, custom]) r.input.addEventListener('change', sync);
  const mixedNote = failed ? (rows.length === 1 ? "Couldn't read the current settings" : "Couldn't read the current settings of some torrents")
    : rows.length > 1 && initial === null ? 'These torrents use different goals. Choose one to apply to all of them.'
    : rows.length > 1 && initial === 'custom' && !sameGoals ? 'Selected torrents have different goals; Save applies these to all.'
    : null;
  const ctl = openSheet({
    title: 'Seeding Goals',
    subtitle: rows.length === 1 ? rows[0].name : `${rows.length} torrents`,
    body: [dflt.node, custom.node, h('div', { class: 'goals' }, goals.rows), mixedNote ? h('p', { class: 'muted small' }, mixedNote) : null, h('p', { class: 'muted small' }, 'When a goal is reached the torrent is paused.')],
    buttons: [],
    focus: null,
  });
  ctl.setButtons([
    { label: 'Cancel', action: () => ctl.close() },
    {
      label: 'Save', kind: 'primary', disabled: mode() === null,
      action: async () => {
        const ids = rows.map((r) => r.id);
        try {
          if (mode() === 'custom') {
            const values = goals.value();
            const patch = initial === 'custom' && sameGoals
              ? Object.fromEntries(Object.entries(values).filter(([key, value]) => value !== first[key]))
              : values;
            if (Object.keys(patch).length) await invoke('set_seeding_goals', { ids, goals: patch });
          } else if (initial !== 'inherited') {
            await invoke('clear_seeding_goals', { ids });
          }
        } catch (e) { toast(errText(e), true); }
        ctl.close(); onDone?.();
      },
    },
  ]);
  save = ctl.defaultBtn;
  goals.setOff(mode() !== 'custom');
  (dflt.input.checked ? dflt.input : custom.input.checked ? custom.input : dflt.input).focus();
}

// ---- Settings ----

const get = (o, path) => path.split('.').reduce((a, k) => a[k], o);
function set(o, path, v) {
  const ks = path.split('.');
  const last = ks.pop();
  ks.reduce((a, k) => a[k], o)[last] = v;
}


/**
 * The desktop-only "Remote access" section of the Settings sheet (the web UI never shows it).
 * It is saved by the sheet's own Save button, in the same flow as the other sections: `save()`
 * calls `set_remote_access` first (only when something changed), so a rejection keeps the sheet
 * open with the error inline and nothing else is written. The form lives in `ra.draft`, so it
 * survives switching sections; `ra.state` is the last reply from the backend.
 */
function remoteAccess() {
  const ra = {
    state: null, draft: null, loadError: null,
    render: null, // set by `section()`: redraws the panel when the data arrives or changes
    async load() {
      try { ra.state = await invoke('get_remote_access'); ra.draft = draftFromState(ra.state); } catch (e) { ra.loadError = errText(e); }
      ra.render?.();
    },
    /** Returns '' when fine, else the message to show (the sheet stays open). */
    async save() {
      if (!ra.draft || !isDirty(ra.draft, ra.state)) return '';
      const bad = Object.values(validate(ra.draft))[0];
      if (bad) throw new Error(bad); // nothing is written; the sheet stays open
      ra.state = await invoke('set_remote_access', buildPayload(ra.draft));
      ra.draft = draftFromState(ra.state);
      return ra.state.error ?? '';
    },
    section() {
      const box = h('div', { class: 'remote' });
      const draw = () => {
        const d = ra.draft;
        if (!d) { box.replaceChildren(h('p', { class: 'psec-note' }, ra.loadError ? `Remote access is unavailable: ${ra.loadError}` : 'Loading…')); return; }
        const errs = () => validate(d);
        const prow = (label, control, note) => h('div', { class: 'prow' }, h('div', { class: 'l' }, label, note ? h('small', {}, note) : null), h('div', { class: 'c' }, control));
        const enable = h('input', { type: 'checkbox', checked: d.enabled, 'aria-label': 'Enable remote access', onchange: (e) => { d.enabled = e.target.checked; sync(); } });
        const hint = h('small', { class: 'err-text' });
        const port = h('input', { class: 'field', type: 'text', inputMode: 'numeric', value: d.port, 'aria-label': 'Port', oninput: (e) => { d.port = e.target.value; sync(); } });
        const lan = h('input', { type: 'checkbox', checked: d.allowLan, 'aria-label': 'Allow access from other devices on the network', onchange: (e) => { d.allowLan = e.target.checked; } });
        const user = h('input', { class: 'field', value: d.username, autocomplete: 'off', spellcheck: 'false', 'aria-label': 'Username', oninput: (e) => { d.username = e.target.value; sync(); } });
        const pass = h('input', { class: 'field', type: 'password', value: d.password, autocomplete: 'new-password', placeholder: d.passwordSet ? 'saved' : '', 'aria-label': 'Password', oninput: (e) => { d.password = e.target.value; sync(); } });
        const dirs = h('ul', { class: 'dirs' });
        const drawDirs = () => dirs.replaceChildren(...(d.allowedDirs.length
          ? d.allowedDirs.map((p) => h('li', {}, h('span', { class: 'chip-text', title: p }, p),
            h('button', { class: 'chip-x', type: 'button', 'aria-label': `Remove ${p}`, html: icon('x', 'sm'), onclick: () => { d.allowedDirs = removeDir(d.allowedDirs, p); drawDirs(); } })))
          : [h('li', { class: 'none' }, 'None: only the download folder.')]));
        const status = h('div', { class: 'rstatus', 'aria-live': 'polite' });
        const drawStatus = () => {
          const st = statusOf(ra.state);
          status.className = `rstatus ${st.kind}`;
          status.replaceChildren(st.text, ...st.urls.flatMap((u) => [' ', h('button', {
            class: 'url', type: 'button', title: 'Copy',
            onclick: async () => { try { await navigator.clipboard.writeText(u); toast('Address copied'); } catch (e) { toast(`Could not copy: ${errText(e)}`, true); } },
          }, u)]));
        };
        function sync() {
          const e = errs();
          enable.disabled = !canEnable(d) && !d.enabled;
          hint.textContent = enable.disabled ? enableHint(d) : '';
          port.setAttribute('aria-invalid', String(parsePort(d.port) === null));
          user.setAttribute('aria-invalid', String(!!e.username));
        }
        const browse = h('button', {
          class: 'btn', type: 'button',
          onclick: async () => { const p = await dialog.open({ directory: true, title: 'Allowed folder' }); if (typeof p === 'string') { d.allowedDirs = addDir(d.allowedDirs, p); drawDirs(); } },
        }, 'Add folder…');
        const folders = h('div', { class: 'prow stack' }, h('div', { class: 'l' }, 'Allowed folders', h('small', {}, 'Where the web UI may save downloads. Empty: the download folder.')),
          h('div', { class: 'c' }, dirs, browse));
        drawDirs(); drawStatus(); sync();
        box.replaceChildren(
          h('div', { class: 'rbox' }, status, h('p', { class: 'psec-note' }, NO_TLS_HINT)),
          prow('Enable remote access', enable, 'Control nerTorrent from a browser on another device.'),
          h('div', { class: 'prow-hint' }, hint),
          prow('Port', port),
          prow('Allow access from other devices on the network', lan, 'Off: only this computer can connect.'),
          prow('Username', user),
          prow('Password', pass, d.passwordSet ? 'Leave empty to keep the saved password.' : null),
          folders,
        );
      };
      ra.render = draw;
      draw();
      return box;
    },
  };
  return ra;
}

export async function settingsSheet() {
  if (opening || sheetOpen()) return;
  opening = true;
  try { ctx.settings = await invoke('get_settings'); } catch (e) { toast(errText(e), true); return; } finally { opening = false; }
  if (sheetOpen()) return;
  const baseline = ctx.settings;
  const draft = structuredClone(baseline);
  const remote = ctx.caps.appSettings ? remoteAccess() : null;
  const prow = (label, control, note) => h('div', { class: 'prow' },
    h('div', { class: 'l' }, label, note ? h('small', {}, note) : null), h('div', { class: 'c' }, control));
  const text = (path, ro = true) => h('input', { class: `field${ro ? ' ro' : ''}`, readOnly: ro, value: get(draft, path), 'aria-label': path });
  const check = (path, label) => h('input', { type: 'checkbox', 'aria-label': label, checked: !!get(draft, path), onchange: (e) => set(draft, path, e.target.checked) });
  const num = (path, min, max) => h('input', {
    class: 'field', type: 'number', min, max, value: get(draft, path),
    oninput: (e) => { if (e.target.value.trim() !== '') set(draft, path, Math.min(max, Math.max(min, Math.round(Number(e.target.value) || 0)))); },
    onchange: (e) => { const v = Math.min(max, Math.max(min, Math.round(Number(e.target.value) || 0))); e.target.value = v; set(draft, path, v); },
  });
  // A number where an empty field means Auto (null).
  const autoNum = (path, min, max) => h('input', {
    class: 'field', type: 'number', min, max, placeholder: 'Auto', value: get(draft, path) ?? '',
    oninput: (e) => { if (e.target.value.trim() === '') set(draft, path, null); else set(draft, path, Math.min(max, Math.max(min, Math.round(Number(e.target.value) || 0)))); },
    onchange: (e) => { const n = Math.round(Number(e.target.value)); if (e.target.value.trim() === '' || !Number.isFinite(n)) { e.target.value = ''; set(draft, path, null); return; } const v = Math.min(max, Math.max(min, n)); e.target.value = v; set(draft, path, v); },
  });
  const sel = (path, options) => {
    const s = h('select', { class: 'field', onchange: (e) => set(draft, path, e.target.value) },
      options.map(([v, l]) => h('option', { value: v, selected: get(draft, path) === v }, l)));
    return s;
  };
  const group = (title, note) => [h('h3', { class: 'pgroup' }, title), note ? h('p', { class: 'psec-note' }, note) : null];
  const limitRow = (label, key) => {
    const f = limitField(label, draft.limits[key], false, (v) => { draft.limits[key] = v; });
    const row = prow(label, f.controls);
    row.querySelector('.l').append(f.note);
    return row;
  };

  const dirInput = text('download_dir');
  const autoUpdatesLabel = 'Check for updates automatically';
  const checkUpdates = ctx.updates && h('button', {
    class: 'btn', type: 'button',
    onclick: async () => {
      checkUpdates.disabled = true;
      checkUpdates.textContent = 'Checking…';
      try {
        const offer = await ctx.updates.checkNow();
        toast(offer ? `nerTorrent ${offer.version} is available` : 'nerTorrent is up to date.');
      } catch (e) { toast(errText(e), true); }
      finally {
        checkUpdates.disabled = false;
        checkUpdates.textContent = 'Check now';
      }
    },
  }, 'Check now');
  const general = () => [
    prow('Default download folder', [dirInput, h('button', {
      class: 'btn', type: 'button', hidden: !ctx.caps.nativeDialogs,
      onclick: async () => { const p = await dialog.open({ directory: true, defaultPath: draft.download_dir }); if (typeof p === 'string') { draft.download_dir = p; dirInput.value = p; } },
    }, 'Browse…')]),
    prow('Start torrents paused', check('start_paused')),
    prow('Appearance', sel('appearance', [['system', 'System'], ['light', 'Light'], ['dark', 'Dark']])),
    prow('State directory', [h('input', { class: 'field ro', readOnly: true, value: ctx.info.state_dir, title: ctx.info.state_dir, 'aria-label': 'State directory' }),
      h('button', { class: 'btn', type: 'button', hidden: !ctx.caps.reveal, onclick: () => invoke('reveal', { savePath: ctx.info.state_dir, name: '' }).catch((e) => toast(errText(e), true)) }, 'Reveal')],
      'Torrent list, resume data and DHT nodes'),
    prow('Keep resume data', check('engine.keep_resume_data'), 'Avoids a full recheck after a restart. Applies after restart.'),
    checkUpdates ? prow(autoUpdatesLabel, [check('auto_check_updates', autoUpdatesLabel), checkUpdates]) : null,
  ];
  const connection = () => {
    const mapped = ctx.status.mapped_port ? `Router forwards external port ${ctx.status.mapped_port} (${ctx.status.mapped_via}).` : ctx.status.portmap_searching ? 'Looking for a router…' : 'No port mapping.';
    return [
      h('p', { class: 'psec-note' }, 'Changes in this section apply after restart.'),
      prow('Listen port', num('engine.listen_port', 0, 65535), `0 picks a random port. Now: ${ctx.status.listen_port ?? '—'}.`),
      prow('Port forwarding', check('engine.enable_portmap'), `UPnP, NAT-PMP, PCP. ${mapped}`),
      prow('Max peers per torrent', num('engine.max_peers_per_torrent', 1, 5000)),
      prow('New connections per second', num('engine.connects_per_second', 1, 1000)),
      prow('Upload slots per torrent', num('engine.upload_slots', 1, 100)),
      prow('Encryption', sel('engine.encryption', [['enabled', 'Enabled'], ['required', 'Required'], ['disabled', 'Disabled']])),
      prow('uTP', sel('engine.utp', [['enabled', 'Enabled'], ['prefer', 'Prefer'], ['disabled', 'Disabled']])),
      prow('DHT', check('engine.enable_dht')),
      prow('Peer exchange (PEX)', check('engine.enable_pex')),
      prow('Trackers', check('engine.enable_trackers')),
      prow('Local peer discovery', check('engine.enable_lsd'), 'Finds peers on your local network.'),
    ];
  };
  const bandwidth = () => {
    const goals = goalFields(draft.seeding, (v) => { draft.seeding = v; });
    return [
      h('p', { class: 'psec-note' }, 'Changes in this section apply immediately.'),
      limitRow('Download limit', 'download_kib'),
      limitRow('Upload limit', 'upload_kib'),
      ...group('Queue', '0 disables that kind of slot.'),
      prow('Active downloads', num('queue.active_downloads', 0, 10000)),
      prow('Active seeds', num('queue.active_seeds', 0, 10000)),
      prow('Active checking', num('queue.active_checking', 0, 10000)),
      prow('Total active', num('queue.active_limit', 0, 100000)),
      ...group('Seeding', 'Default goals for torrents without their own. When a goal is reached the torrent is paused.'),
      ...goals.rows,
    ];
  };
  const advanced = () => [
    h('p', { class: 'psec-note' }, 'Changes in this section apply after restart, except preallocation.'),
    prow('Preallocation', sel('preallocation', [['sparse', 'Sparse'], ['full', 'Full'], ['none', 'None']]), 'How space is reserved for new downloads.'),
    prow('Create symlinks from torrents (BEP 47)', check('engine.create_symlinks'), 'Only for torrents you trust; never overwrites files.'),
    prow('Store buffer (MiB)', autoNum('engine.store_buffer_mib', 1, 4095), 'Memory for blocks waiting to be written. Auto: RAM/128, 64–128 MiB. Empty uses Auto.'),
    prow('Sync threshold (MiB)', num('engine.sync_threshold_mib', 0, 65536), 'Written bytes after which files are flushed'),
    prow('Resume checkpoint interval (s)', num('engine.checkpoint_secs', 1, 3600)),
    prow('Disk threads', autoNum('engine.disk_threads', 1, 64), 'Auto: one per 4 cores, 4–8. Empty uses Auto.'),
    prow('Hasher threads', autoNum('engine.hasher_threads', 1, 64), 'Auto: one per 2 cores, 2–16. Empty uses Auto.'),
    prow('Network worker threads', autoNum('engine.worker_threads', 1, 16), 'Auto: one per 4 cores, 4–16. Empty uses Auto.'),
    prow('Largest accepted magnet metadata (KiB)', num('engine.max_metadata_kib', 16, 65536)),
  ];
  const sections = [['General', general], ['Connection', connection], ['Bandwidth', bandwidth], ['Advanced', advanced]];
  if (remote) sections.push(['Remote access', () => [remote.section()]]);
  const panel = h('div', { class: 'panel' });
  const nav = h('nav', { 'aria-label': 'Settings sections' });
  const show = (i) => {
    panel.replaceChildren(...sections[i][1]());
    [...nav.children].forEach((b, j) => (j === i ? b.setAttribute('aria-current', 'true') : b.removeAttribute('aria-current')));
  };
  sections.forEach(([name], i) => nav.append(h('button', { type: 'button', onclick: () => show(i) }, name)));
  show(0);
  if (remote) remote.load();
  const ctl = openSheet({ title: 'Settings', width: 'w560', body: h('div', { class: 'prefs' }, nav, panel), buttons: [], focus: null });
  const restartButtons = () => [
    { label: 'Later', action: () => ctl.close() },
    {
      label: 'Restart engine', kind: 'primary',
      action: async () => {
        try { await invoke('restart_engine'); toast('Engine restarted'); } catch (e) { toast(errText(e), true); }
        ctl.close();
      },
    },
  ];
  ctl.setButtons([
    { label: 'Cancel', action: () => ctl.close() },
    {
      label: 'Save', kind: 'primary',
      action: async () => {
        try {
          let remoteErr = '';
          try { remoteErr = (await remote?.save()) ?? ''; } catch (e) { ctl.setMessage(`Remote access: ${errText(e)}`); show(sections.length - 1); return; }
          if (remoteErr) show(sections.length - 1); // the section re-draws with the new status/error
          const { restart, warning } = await invoke('set_settings', { baseline, settings: draft });
          ctx.settings = await invoke('get_settings');
          if (warning) toast(`Saved, but not applied to the running engine: ${warning}`, true);
          applyTheme(ctx.settings.appearance);
          window.dispatchEvent(new Event('settings-changed'));
          if (restart) { ctl.setMessage(remoteErr ? `Remote access: ${remoteErr}` : 'Some changes apply after the engine restarts.'); ctl.setButtons(restartButtons()); }
          else if (remoteErr) ctl.setMessage(`Remote access: ${remoteErr}`);
          else ctl.close();
        } catch (e) { toast(errText(e), true); }
      },
    },
  ]);
  nav.firstElementChild.focus();
}

// ---- Web: move storage and settings ----

/** Move the torrents' data: the folder is typed, since a browser cannot browse the server. */
export function moveSheet(rows, onDone) {
  const folder = folderField(rows[0].save_path, 'Move to');
  const error = h('div', { class: 'err-text', role: 'alert', hidden: true });
  const ctl = openSheet({
    title: 'Move Storage',
    subtitle: rows.length === 1 ? rows[0].name : `${rows.length} torrents`,
    body: [folder.node, error],
    buttons: [],
    focus: folder.input,
  });
  ctl.setButtons([
    { label: 'Cancel', action: () => ctl.close() },
    {
      label: 'Move', kind: 'primary',
      action: async () => {
        const dir = folder.input.value.trim();
        if (!dir) return;
        error.hidden = true;
        const failures = [];
        for (const r of rows) {
          try { await invoke('move_storage', { id: r.id, savePath: dir }); } catch (e) { failures.push(rows.length > 1 ? `${r.name}: ${errText(e)}` : errText(e)); }
        }
        onDone?.();
        if (!failures.length) { rememberPath(dir); ctl.close(); return; }
        error.textContent = failures.join('\n');
        error.hidden = false;
      },
    },
  ]);
  folder.input.select();
}

/**
 * The browser's Settings: what `ntd` lets a session change (default folder, global limits, queue
 * sizes, default seeding goals), the browser-only appearance, and Log out.
 */
export async function webSettingsSheet() {
  if (opening || sheetOpen()) return;
  opening = true;
  try { await loadWebSettings(invoke, ctx); } catch (e) { toast(errText(e), true); return; } finally { opening = false; }
  if (sheetOpen()) return;
  const s = ctx.session;
  const draft = {
    download_dir: s.download_dir ?? '',
    speed_limit_down_enabled: !!s.speed_limit_down_enabled, speed_limit_down: s.speed_limit_down ?? 0,
    speed_limit_up_enabled: !!s.speed_limit_up_enabled, speed_limit_up: s.speed_limit_up ?? 0,
    download_queue_enabled: !!s.download_queue_enabled, download_queue_size: s.download_queue_size ?? 0,
    seed_queue_enabled: !!s.seed_queue_enabled, seed_queue_size: s.seed_queue_size ?? 0,
  };
  let goals = goalsFromSession(s);
  // What the sheet opened with: Save sends only the settings edited here, so a value another
  // client changed meanwhile is not overwritten with this sheet's stale copy.
  const opened = { ...draft, ...goalsToSession(goals) };
  let appearance = readAppearance();
  const prow = (label, control, note) => h('div', { class: 'prow' },
    h('div', { class: 'l' }, label, note ? h('small', {}, note) : null), h('div', { class: 'c' }, control));
  const dir = folderField(draft.download_dir, 'Default download folder');
  dir.input.addEventListener('input', () => { draft.download_dir = dir.input.value; });
  const speed = (label, key) => {
    const f = limitField(label, draft[`${key}_enabled`] ? draft[key] : null, false, (v) => {
      draft[`${key}_enabled`] = v != null;
      if (v != null) draft[key] = v;
    }, 'kB');
    const row = prow(label, f.controls);
    row.querySelector('.l').append(f.note);
    return row;
  };
  // `base` is download_queue or seed_queue: the server fields are <base>_size and <base>_enabled.
  const queue = (label, base) => {
    const key = `${base}_size`;
    const en = `${base}_enabled`;
    const on = h('input', { type: 'checkbox', checked: draft[en] });
    const n = h('input', { class: 'field num', type: 'number', min: 0, max: 10000, step: 1, value: draft[key], disabled: !draft[en], 'aria-label': label });
    on.addEventListener('change', () => { draft[en] = on.checked; n.disabled = !on.checked; });
    n.addEventListener('change', () => { const v = intIn(n, 0, 10000, draft[key]); n.value = v; draft[key] = v; });
    return prow(label, [n, h('label', { class: 'chk' }, on, h('span', {}, 'Limit'))]);
  };
  const theme = h('select', { class: 'field', 'aria-label': 'Appearance',
    onchange: (e) => { appearance = e.target.value; applyTheme(appearance); } },
    [['system', 'System'], ['light', 'Light'], ['dark', 'Dark']].map(([v, l]) => h('option', { value: v, selected: appearance === v }, l)));
  const goalFieldsView = goalFields({ ...goals, action_on_reach: 'pause' }, (v) => { goals = v; });
  const body = [
    h('h3', { class: 'pgroup first' }, 'Downloads'),
    prow('Default download folder', dir.node.querySelector('.hrow'), 'Must be inside an allowed folder.'),
    h('h3', { class: 'pgroup' }, 'Speed limits'),
    speed('Download limit', 'speed_limit_down'),
    speed('Upload limit', 'speed_limit_up'),
    h('h3', { class: 'pgroup' }, 'Queue'),
    queue('Active downloads', 'download_queue'),
    queue('Active seeds', 'seed_queue'),
    h('h3', { class: 'pgroup' }, 'Default seeding goals'),
    h('p', { class: 'psec-note' }, 'For torrents without their own goals. When a goal is reached the torrent is paused.'),
    ...goalFieldsView.rows,
    h('h3', { class: 'pgroup' }, 'This browser'),
    prow('Appearance', theme),
    transport?.caps.logout ? prow('Session', h('button', { class: 'btn', type: 'button', onclick: async () => {
      try { await transport.logout(); } catch (e) { toast(errText(e), true); }
    } }, 'Log out')) : null,
  ];
  const ctl = openSheet({ title: 'Settings', width: 'w560', body: h('div', { class: 'webprefs' }, body), buttons: [], focus: null,
    onCancel: (c) => { applyTheme(ctx.settings.appearance); c.close(); } });
  ctl.setButtons([
    { label: 'Cancel', action: (c) => c.cancel() },
    {
      label: 'Save', kind: 'primary',
      action: async () => {
        const next = { ...draft, download_dir: draft.download_dir.trim(), ...goalsToSession(goals) };
        const groups = [['download_dir'], ['speed_limit_down_enabled', 'speed_limit_down'],
          ['speed_limit_up_enabled', 'speed_limit_up'], ['download_queue_enabled', 'download_queue_size'],
          ['seed_queue_enabled', 'seed_queue_size'], ['seed_ratio_limited', 'seed_ratio_limit'],
          ['idle_seeding_limit_enabled', 'idle_seeding_limit']];
        const update = {};
        for (const keys of groups) {
          if (keys.some((k) => next[k] !== opened[k])) for (const k of keys) if (k in next) update[k] = next[k];
        }
        if (!update.download_dir) delete update.download_dir;
        try {
          if (Object.keys(update).length) await invoke('set_session_settings', update);
          saveAppearance(appearance);
          if (update.download_dir) rememberPath(update.download_dir);
          await loadWebSettings(invoke, ctx);
          ctx.settings.appearance = appearance;
          applyTheme(appearance);
          window.dispatchEvent(new Event('settings-changed'));
          ctl.close();
        } catch (e) { toast(errText(e), true); }
      },
    },
  ]);
  ctl.el.querySelector('input:not(:disabled)')?.focus();
}
