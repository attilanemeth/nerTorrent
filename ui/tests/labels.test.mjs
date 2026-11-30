import assert from 'node:assert/strict';
import { test } from 'node:test';
import { labelChips, planLabelEdits } from '../filter.js';

const r = (id, ...labels) => ({ id, labels });

test('single selection: add and remove', () => {
  assert.deepEqual(planLabelEdits([r('1', 'a', 'b')], ['c'], ['a']), [{ ids: ['1'], labels: ['b', 'c'] }]);
});

test('partial label untouched stays per torrent', () => {
  const rows = [r('1', 'movies', 'tv'), r('2', 'movies'), r('3', 'movies', 'tv')];
  assert.deepEqual(planLabelEdits(rows, ['new'], []), [
    { ids: ['1', '3'], labels: ['movies', 'tv', 'new'] },
    { ids: ['2'], labels: ['movies', 'new'] },
  ]);
});

test('removing a partial label removes it everywhere', () => {
  const rows = [r('1', 'movies', 'tv'), r('2', 'movies'), r('3', 'TV')];
  assert.deepEqual(planLabelEdits(rows, [], ['tv']), [
    { ids: ['1'], labels: ['movies'] },
    { ids: ['3'], labels: [] },
  ]);
});

test('adding is case-insensitive and keeps existing spelling', () => {
  const rows = [r('1', 'Linux'), r('2', 'iso')];
  assert.deepEqual(planLabelEdits(rows, ['linux'], []), [{ ids: ['2'], labels: ['iso', 'linux'] }]);
});

test('identical results are grouped', () => {
  const rows = [r('1', 'a'), r('2', 'a'), r('3')];
  assert.deepEqual(planLabelEdits(rows, ['b'], []), [
    { ids: ['1', '2'], labels: ['a', 'b'] },
    { ids: ['3'], labels: ['b'] },
  ]);
});

test('no-op when nothing changes', () => {
  const rows = [r('1', 'a'), r('2', 'a', 'b')];
  assert.deepEqual(planLabelEdits(rows, [], []), []);
  assert.deepEqual(planLabelEdits(rows, ['A'], ['zzz']), []);
});

test('chip view model counts', () => {
  const rows = [r('1', 'movies', 'tv-sonarr'), r('2', 'movies'), r('3', 'Movies', 'tv-sonarr')];
  assert.deepEqual(labelChips(rows), [
    { label: 'movies', count: 3, total: 3, partial: false },
    { label: 'tv-sonarr', count: 2, total: 3, partial: true },
  ]);
  assert.deepEqual(labelChips(rows, ['TV-Sonarr', 'x'], ['movies']), [
    { label: 'tv-sonarr', count: 3, total: 3, partial: false },
    { label: 'x', count: 3, total: 3, partial: false },
  ]);
  assert.deepEqual(labelChips([], ['x']), [{ label: 'x', count: 0, total: 0, partial: false }]);
});
