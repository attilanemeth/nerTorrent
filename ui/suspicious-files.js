import { icon } from './icons.js';
import { fmtInt, h, setText, visibleFilePath } from './util.js';

export const isContentRisk = (risk) => risk === 'danger' || risk === 'caution';

export function contentReason(reason, path = '') {
  const parts = path.split('/');
  const leaf = parts.at(-1).replace(/[. ]+$/, '');
  const match = /\.([a-z0-9]+)$/i.exec(leaf);
  const ext = match?.[0] ?? (parts.some((part) => /\.app$/i.test(part)) ? '.app' : null);
  const type = (label) => ext ? `${label} (${ext})` : label;
  switch (reason) {
    case 'spoofed_name': return 'Name contains reversed-text characters';
    case 'double_extension': {
      const first = match && /\.[a-z0-9]+$/i.exec(leaf.slice(0, match.index).replace(/[. ]+$/, ''));
      return first ? `Real extension hidden (${first[0]}${ext})` : 'Real extension hidden';
    }
    case 'shortcut': return type('Windows shortcut');
    case 'program_in_media': return `${type('Program')} in a video torrent`;
    case 'installer_next_to_media': return 'Installer next to the video';
    case 'script_in_media': return `${type('Script')} in a video torrent`;
    case 'not_media_despite_name':
      return `Looks like a video release, but the main file is ${isArchiveExt(ext) ? 'an archive' : 'a program'}`;
    default: return '';
  }
}

const isArchiveExt = (ext) => /^\.(zip|rar|7z|arj|iso|img|dmg)$/i.test(ext ?? '');

function leafExt(path = '') {
  const leaf = path.split('/').at(-1).replace(/[. ]+$/, '');
  return /\.[a-z0-9]+$/i.exec(leaf)?.[0] ?? null;
}

// Risk of one flagged file, from its reason and path (mirrors the engine's rules).
export function flagRisk(reason, path = '') {
  const ext = leafExt(path);
  switch (reason) {
    case 'script_in_media': return 'caution';
    case 'shortcut': return /^\.url$/i.test(ext ?? '') ? 'caution' : 'danger';
    case 'not_media_despite_name': return isArchiveExt(ext) ? 'caution' : 'danger';
    default: return 'danger';
  }
}

export function warningGlyph(label, risk = 'caution') {
  return h('span', { class: 'content-glyph', role: 'img', 'aria-label': label,
    'data-risk': risk, title: label, html: icon('triangle-alert', 'sm') });
}

export function torrentWarningGlyph() {
  const glyph = warningGlyph('Contains suspicious files');
  glyph.hidden = true;
  return glyph;
}

export function updateTorrentWarning(glyph, risk) {
  glyph.hidden = !isContentRisk(risk);
  if (!glyph.hidden) glyph.dataset.risk = risk;
}

function warningMessage({ risk, media, reasons }) {
  if (risk === 'caution') return 'This torrent also contains scripts or shortcuts. Check them before you open anything.';
  if (media || reasons.some((reason) => ['program_in_media', 'installer_next_to_media', 'not_media_despite_name'].includes(reason))) {
    return 'This torrent contains programs disguised as video. Files like these are a common way to spread malware.';
  }
  return 'Some files in this torrent hide what they really are. Files like these are a common way to spread malware.';
}

export function contentBanner(warning, { selectDanger, showSelection = false, name } = {}) {
  if (!isContentRisk(warning?.risk)) return null;
  const samples = warning.samples.slice(0, 5);
  const selected = showSelection ? h('span', { class: 'content-warning-note', role: 'status' }) : null;
  const select = selectDanger ? h('button', { type: 'button', class: 'add-text-button', onclick: selectDanger }, 'Select them') : null;
  const node = h('div', { class: 'content-warning', 'data-risk': warning.risk },
    name ? h('strong', {}, name) : null,
    h('p', {}, warningMessage(warning)),
    samples.length ? h('ul', {}, samples.map(({ index, path, reason }) => h('li', {},
      h('bdi', {}, path ? visibleFilePath(path) : `File ${Number(index) + 1}`),
      ' · ', contentReason(reason, path)))) : null,
    warning.indices_truncated ? h('p', { class: 'content-warning-note' },
      `${fmtInt(warning.flagged_files)} flagged files · ${fmtInt(warning.index_count ?? warning.flagged_indices.length)} in the preview index`) : null,
    selected ? h('div', { class: 'content-warning-actions' }, select, selected) : null);

  return {
    node,
    update(count, busy) {
      if (select) select.disabled = busy || count === warning.flagged_files;
      if (!selected) return;
      setText(selected, count > 0 ? `${fmtInt(count)} flagged ${count === 1 ? 'file' : 'files'} selected` : '');
    },
  };
}
