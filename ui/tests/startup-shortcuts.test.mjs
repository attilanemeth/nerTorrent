import assert from 'node:assert/strict';
import { test } from 'node:test';
import { installSheetDom } from './fixtures/sheet-dom.js';

installSheetDom(['tbody', 'thead', 'main', 'tabs', 'tabpanel', 'menu-root', 'toolbar', 'filterbar', 'alt-speed', 'alt-speed-label']);
globalThis.window = new EventTarget();
globalThis.HTMLInputElement = class extends Node {};
globalThis.HTMLTextAreaElement = class extends Node {};
globalThis.HTMLSelectElement = class extends Node {};

const requests = [];
// Keep boot waiting before it builds the toolbar and filter bar.
const pendingInfo = new Promise(() => {});
globalThis.fetch = (url) => {
  requests.push(url);
  return pendingInfo;
};
await import('../main.js');

for (const key of ['n', 'i', 'f']) {
  test(`Ctrl+${key.toUpperCase()} passes through while startup info is pending`, async () => {
    assert.deepEqual(requests, ['/api/v1/info']);
    assert.equal(document.getElementById('toolbar').children.length, 0);
    assert.equal(document.getElementById('filterbar').children.length, 0);
    const event = Object.assign(new Event('keydown', { cancelable: true }), { key, ctrlKey: true });
    const allowed = document.dispatchEvent(event);
    // Node's EventTarget reports listener exceptions on the next tick.
    await new Promise(setImmediate);
    assert.equal(allowed, true);
  });
}
