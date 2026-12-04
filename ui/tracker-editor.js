// Tracker tier text and the validation shared by both transports' editor.
const MAX_TRACKERS = 32;
const MAX_URL_BYTES = 4096;
const encoder = new TextEncoder();
const INVALID_URL = 'not a valid http(s) or udp tracker URL';

export const formatTrackerTiers = (tiers) => tiers.map((tier) => tier.join('\n')).join('\n\n');

function trackerUrl(raw) {
  if (!/^(?:https?|udp):\/\/[^/]/i.test(raw) || /[\s\p{Cc}\\#]/u.test(raw)
      || encoder.encode(raw).length > MAX_URL_BYTES) return null;
  try {
    const url = new URL(raw);
    if (!url.hostname || url.port === '0' || (url.protocol === 'udp:' && !url.port)
        || encoder.encode(url.href).length > MAX_URL_BYTES) return null;
    return url.href;
  } catch {
    return null;
  }
}

export function parseTrackerTiers(text) {
  const tiers = [];
  let tier = [];
  const errors = [];
  const seen = new Set();
  let count = 0;
  let tierCount = 0;
  let hasUrl = false;
  for (const [index, raw] of text.split('\n').entries()) {
    const line = raw.trim();
    if (!line) {
      if (tier.length) tiers.push(tier);
      tier = [];
      hasUrl = false;
      continue;
    }
    if (!hasUrl) tierCount++;
    hasUrl = true;
    count++;
    if (count > MAX_TRACKERS) continue;
    const url = trackerUrl(line);
    if (!url || seen.has(url)) {
      errors.push(`Line ${index + 1}: ${url ? 'duplicate tracker URL' : INVALID_URL}`);
      continue;
    }
    seen.add(url);
    tier.push(line);
  }
  if (tier.length) tiers.push(tier);
  if (count > MAX_TRACKERS) errors.push(`At most ${MAX_TRACKERS} trackers are allowed`);
  const summary = `${count} tracker${count === 1 ? '' : 's'} in ${tierCount} tier${tierCount === 1 ? '' : 's'}`;
  return { tiers, errors, summary };
}

export function trackerDraft(id, original, revision, text) {
  const { tiers, errors, summary } = parseTrackerTiers(text);
  const changed = formatTrackerTiers(tiers) !== formatTrackerTiers(original);
  return {
    errors, summary,
    payload: !errors.length && changed ? { id, tiers, ifCurrent: revision } : null,
  };
}
