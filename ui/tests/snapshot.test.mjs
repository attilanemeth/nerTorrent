import assert from 'node:assert/strict';
import { test } from 'node:test';
import { createSnapshotOrder } from '../diff.js';

const push = (generation, version) => ({ generation, snapshot: { version } });

test('desktop accepts the current engine after restart and rejects late pushes or pulls', () => {
  const order = createSnapshotOrder();
  assert.equal(order.accept(push(0, '42')), true);
  assert.equal(order.accept(push(0, '41')), false);
  assert.equal(order.accept(push(1, '0')), true);
  assert.equal(order.accept(push(0, '43')), false);
  assert.equal(order.accept(push(1, '1')), true);
  assert.equal(order.accept(push(1, '0')), false);
  assert.equal(order.accept(push(1, '1')), true);
});

test('snapshot versions compare exactly across the 64-bit wire range', () => {
  const order = createSnapshotOrder();
  assert.equal(order.accept(push(0, '18446744073709551615')), true);
  assert.equal(order.accept(push(0, '18446744073709551614')), false);
});
