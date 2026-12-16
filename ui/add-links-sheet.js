import { contentBanner } from './suspicious-files.js';
import { h, parseLinkBatch, setText, visibleFilePath } from './util.js';

const labels = {
  queued: 'Needs review', fetching: 'Downloading…', fetched: 'Waiting for preview…',
  previewing: 'Reading file list…', ready: 'Ready', adding: 'Adding…',
  invalid: 'Invalid', failed: 'Failed', library: 'Already in library',
  'batch-duplicate': 'Duplicate in list', added: 'Added',
};

function summaryText(rows) {
  const count = (predicate) => rows.filter(predicate).length;
  const total = rows.length;
  return [
    `${total} ${total === 1 ? 'link' : 'links'}`,
    ...[
      [count((row) => row.status === 'ready'), 'ready'],
      [count((row) => row.status === 'added'), 'added'],
      [count((row) => ['batch-duplicate', 'library'].includes(row.status)), 'duplicate'],
      [count((row) => row.status === 'invalid'), 'invalid'],
      [count((row) => row.status === 'failed'), 'failed'],
    ].filter(([n]) => n).map(([n, label]) => `${n} ${label}`),
  ].join(' · ');
}

export function linkBatchSheet({ openSheet, makeBatch, dest, paused, autoStart, onShowTorrent }) {
  const summary = h('p', { class: 'muted', role: 'status', 'aria-live': 'polite', tabindex: '-1' });
  const progress = h('p', { class: 'muted', role: 'status' });
  const list = h('ol', { class: 'link-batch-list', role: 'list', 'aria-label': 'Links' });
  const editor = h('textarea', { class: 'field link-text', rows: 5, spellcheck: false, 'aria-label': 'One link per line' });
  const editList = h('button', { type: 'button', class: 'add-text-button', onclick: openEditor }, 'Edit list');
  const listHead = h('div', { class: 'link-list-head' }, h('span', { class: 'lbl' }, 'Links'), editList);
  const editError = h('p', { class: 'err-text', role: 'alert' });
  const rowViews = new Map();
  let editingList = false;
  let editingLine;
  let closing = false;
  let footerKey;
  const batch = makeBatch(render);
  const ctl = openSheet({
    title: 'Add Links', width: 'w680 link-batch', focus: summary,
    body: [summary, progress, listHead, list, editor, editError, ...dest.nodes, paused.node, autoStart.node],
    buttons: [], onCancel: cancel, onClose: () => { void batch.stop(); },
  });

  function cancel(sheet) {
    if (!editingList) { void close(sheet); return; }
    editingList = false;
    editError.textContent = '';
    render();
    editList.focus();
  }

  async function close(sheet, next) {
    if (closing) return;
    closing = true;
    render();
    await batch.stop();
    sheet.close(next);
  }

  function openEditor() {
    editingList = true;
    editor.value = batch.state.rows.map((row) => row.value).join('\n');
    render();
    editor.focus();
  }

  function applyList() {
    const parsed = parseLinkBatch(editor.value);
    editError.textContent = parsed.error ?? '';
    if (parsed.error) { editor.focus(); return; }
    editingList = false;
    batch.replace(parsed.rows);
    (editList.hidden ? summary : editList).focus();
  }

  function rowView(row, locked) {
    const line = row.line;
    const editing = editingLine === line;
    const label = row.chooseFiles ? 'Added · Choose files' : labels[row.status];
    const action = (name, handler) => h('button', {
      type: 'button', class: 'add-text-button', disabled: locked, 'aria-label': `${name}, line ${line}`, onclick: handler,
    }, name);
    const open = () => { void close(ctl, () => onShowTorrent(row.id, row.chooseFiles)); };
    const name = visibleFilePath(row.name.slice(0, 256));
    const status = h('span', { class: 'link-row-status', 'data-status': row.status },
      label, row.skipDanger && row.warning ? ` · ${row.warning.danger_files} skipped` : '');
    const edit = () => {
      editingLine = line;
      render();
      rowViews.get(line).node.querySelector('.field').focus();
    };
    const children = [
      h('div', { class: 'link-row' },
        h('span', { class: 'link-row-line' }, line),
        h('span', { class: 'link-row-source' }, row.kind === 'magnet' ? 'Magnet' : row.kind === 'url' ? 'URL' : '—'),
        h('bdi', { class: 'link-row-name', title: name }, name),
        status,
        h('div', { class: 'link-row-actions' },
          row.status === 'invalid' && !editing ? action('Edit', edit) : null,
          ['added', 'library'].includes(row.status)
            ? (row.id != null && onShowTorrent ? action(row.chooseFiles ? 'Choose files' : row.status === 'library' ? 'Show existing' : 'Show torrent', open) : null)
            : action('Remove', () => {
              editingLine = undefined;
              batch.remove(line);
              summary.focus();
            }))),
    ];
    if (row.duplicateOf != null) children.push(h('p', { class: 'muted link-row-note' }, `Same as line ${row.duplicateOf}`));
    if (row.error) children.push(h('p', { class: 'err-text link-row-note' }, visibleFilePath(row.error)));
    if (row.warning && row.status !== 'batch-duplicate') {
      const banner = contentBanner(row.warning, {
        showSelection: true,
        selectDanger: row.skipDanger ? () => {
          batch.selectDanger(line);
          rowViews.get(line).node.querySelector('summary').focus();
        } : undefined,
      });
      banner.update(row.warning.flagged_files - (row.skipDanger ? row.warning.danger_files : 0), locked);
      children.push(h('details', { class: 'link-row-note' }, h('summary', {}, 'Suspicious files'), banner.node));
    }
    if (editing) {
      const error = h('p', { class: 'err-text', role: 'alert' });
      const field = h('input', { class: 'field', type: 'text', value: row.value, disabled: locked,
        'aria-label': `Link on line ${line}`, spellcheck: false, autocomplete: 'off',
        onkeydown: (event) => {
          if (event.isComposing || !['Enter', 'Escape'].includes(event.key)) return;
          event.preventDefault();
          event.stopPropagation();
          if (event.key === 'Enter') save();
          else cancel();
        },
      });
      function save() {
        const problem = batch.edit(line, field.value);
        if (problem) { error.textContent = problem; return; }
        cancel();
      }
      function cancel() {
        editingLine = undefined;
        render();
        (rowViews.get(line).node.querySelector('button') ?? summary).focus();
      }
      children.push(h('div', { class: 'link-row-edit' }, field, action('Save', save), action('Cancel edit', cancel), error));
    }
    return children;
  }

  function render() {
    const state = batch.state;
    const { rows, reading, adding, waiting, submitted, needsReview, addCount, failedCount } = state;
    const locked = reading || adding || closing;
    setText(summary, summaryText(rows));
    setText(progress, closing && adding ? 'Waiting for the current add to finish…'
      : adding ? 'Adding links…' : reading ? 'Reviewing links…'
      : waiting ? 'Waiting for space to review more links. Add or remove reviewed links to continue.' : '');
    progress.hidden = !progress.textContent;
    editor.hidden = !editingList;
    list.hidden = listHead.hidden = editingList;
    editList.hidden = submitted;
    editList.disabled = locked || editingLine != null;
    dest.setDisabled(submitted || closing);
    paused.input.disabled = autoStart.input.disabled = submitted || closing;
    autoStart.node.hidden = !(state.hasMagnets || state.mayFetch);

    const keep = new Set(rows.map(({ line }) => line));
    for (const [line, view] of rowViews) {
      if (keep.has(line)) continue;
      view.node.remove();
      rowViews.delete(line);
    }
    if (!editingList) {
      rows.forEach((row, i) => {
        let view = rowViews.get(row.line);
        if (!view) {
          view = { node: h('li') };
          rowViews.set(row.line, view);
        }
        const at = list.children[i];
        if (at !== view.node) list.insertBefore(view.node, at ?? null);
        const key = [row.value, row.name, row.kind, row.status, row.error, row.warning, row.id, row.duplicateOf,
          row.chooseFiles, row.skipDanger, locked, editingLine === row.line];
        if (!view.key || key.some((part, k) => part !== view.key[k])) {
          const open = view.node.querySelector('details')?.open;
          view.node.replaceChildren(...rowView(row, locked));
          const details = view.node.querySelector('details');
          if (open && details) details.open = true;
          view.key = key;
        }
      });
    }

    const busy = reading || adding;
    const buttons = [{
      label: closing ? 'Stopping…' : busy ? 'Stop' : submitted ? 'Close' : editingList ? 'Cancel edit' : 'Cancel',
      disabled: closing, action: (c) => c.cancel(),
    }];
    if (editingList) {
      buttons.push({ label: 'Use list', kind: 'primary', action: applyList });
    } else if (!busy && !closing) {
      const disabled = editingLine != null;
      if (failedCount) buttons.push({ label: `Retry failed (${failedCount})`, disabled, action: () => batch.retry() });
      if (needsReview) buttons.push({ label: 'Review links', kind: 'primary', disabled, action: () => batch.review() });
      else if (addCount) buttons.push({ label: `Add ${addCount}`, kind: 'primary', action: () => {
        batch.submit(submitted ? undefined : {
          ...dest.submission(), paused: paused.input.checked, autoConfirm: autoStart.input.checked,
        });
      }, disabled });
    }
    const key = buttons.map(({ label, disabled }) => `${label}:${!!disabled}`).join('|');
    if (key !== footerKey) {
      const hadFocus = Array.from(ctl.foot.children).includes(document.activeElement);
      ctl.setButtons(buttons);
      if (hadFocus) (ctl.defaultBtn ?? ctl.foot.querySelector('button')).focus();
      footerKey = key;
    }
  }

  render();
}
