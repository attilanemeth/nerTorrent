import assert from 'node:assert/strict';
import { test } from 'node:test';

import * as l from '../label-defaults.js';

const defs = [
  { name: 'TV', download_dir: '/data/tv' },
  { name: 'Movies', download_dir: '/data/movies' },
  { name: 'Archive', download_dir: null },
];

test('the folder follows the first label with a folder, ignoring case', () => {
  const d = l.createDestination({ definitions: defs, fallback: '/dl' });
  assert.equal(d.folder, '/dl');
  d.addLabels('archive, tv');
  assert.equal(d.folder, '/data/tv');
  d.setLabels(['movies', 'TV']);
  assert.equal(d.folder, '/data/movies');
  assert.equal(d.labelFolder, '/data/movies');
});

test('removing the winning label picks the next mapped label', () => {
  const d = l.createDestination({ definitions: defs, fallback: '/dl', labels: ['Movies', 'TV'] });
  assert.equal(d.folder, '/data/movies');
  d.removeLabel('movies');
  assert.equal(d.folder, '/data/tv');
  d.removeLabel('TV');
  assert.equal(d.folder, '/dl');
});

test('manual folder survives label changes', () => {
  const d = l.createDestination({ definitions: defs, fallback: '/dl' });
  d.chooseFolder('/mnt/x');
  d.addLabels('TV');
  d.removeLabel('TV');
  d.setLabels(['Movies']);
  assert.equal(d.manual, true);
  assert.equal(d.folder, '/mnt/x');
  assert.deepEqual(d.submission(), { labels: ['Movies'], savePath: '/mnt/x' });
});

test('reset restores automatic mode', () => {
  const d = l.createDestination({ definitions: defs, fallback: '/dl', labels: ['TV'] });
  d.chooseFolder('/mnt/x');
  d.useDefault();
  assert.equal(d.manual, false);
  assert.equal(d.folder, '/data/tv');
  d.chooseFolder('   ');
  assert.equal(d.manual, false);
});

test('automatic mode omits save_path entirely', () => {
  const d = l.createDestination({ definitions: defs, fallback: '/dl', labels: ['TV'] });
  const submission = d.submission();
  assert.deepEqual(submission, { labels: ['TV'] });
  assert.equal('savePath' in submission, false);
  assert.deepEqual(l.createDestination({ definitions: [], fallback: '/dl' }).submission(), {});
  assert.deepEqual(l.createDestination({ savePath: '/carried' }).submission(), { savePath: '/carried' });
});

test('definitions are normalized, validated and edited as new lists', () => {
  assert.deepEqual(l.definitionsOf({ label_definitions: [{ name: 'A', download_dir: '' }, { name: 'B', download_dir: '/b' }, null] }),
    [{ name: 'A', download_dir: null }, { name: 'B', download_dir: '/b' }]);
  assert.deepEqual(l.definitionsOf({}), []);
  assert.equal(l.validateName(defs, ' tv '), '"tv" already exists.');
  assert.match(l.validateName(defs, '  '), /Enter a label/);
  assert.match(l.validateName(defs, 'a,b'), /comma/);
  assert.match(l.validateName(defs, 'x'.repeat(129)), /128 bytes/);
  assert.equal(l.validateName(defs, 'New'), '');
  const added = l.withDefinition(defs, ' New ', ' ');
  assert.deepEqual(added.at(-1), { name: 'New', download_dir: null });
  assert.equal(defs.length, 3);
  assert.deepEqual(l.withFolder(defs, 0, '').at(0), { name: 'TV', download_dir: null });
  assert.deepEqual(l.withFolder(defs, 2, ' /a ').at(2), { name: 'Archive', download_dir: '/a' });
  assert.deepEqual(l.withoutDefinition(defs, 1).map((d) => d.name), ['TV', 'Archive']);
  assert.equal(l.definitionsUpdate(defs, structuredClone(defs)), undefined);
  assert.deepEqual(l.definitionsUpdate(defs, []), []);
});

test('suggestions merge defined and used labels without duplicates', () => {
  assert.deepEqual(l.labelSuggestions(defs, ['tv', 'Other']), ['TV', 'Movies', 'Archive', 'Other']);
  assert.equal(l.definitionsEditable({}), true);
  assert.equal(l.definitionsEditable({ label_definitions_editable: false }), false);
});
