import assert from 'node:assert/strict';
import { test } from 'node:test';
import { binPieces, unpackPieceMap } from '../detail-pieces.js';

const map = (count, ...bytes) => ({ piece_count: count, packed: Buffer.from(bytes).toString('base64') });

test('piece map reads low bits first and ignores padding after an odd piece count', () => {
  const unpacked = unpackPieceMap(map(5, 0xe4, 0x01));
  const { bins, verified, downloading } = binPieces(unpacked, 100);
  assert.deepEqual(bins.map(({ state }) => state), [0, 1, 2, 3, 1]);
  assert.deepEqual(bins.map(({ start, end }) => [start, end]), [[0, 1], [1, 2], [2, 3], [3, 4], [4, 5]]);
  assert.equal(verified, 2);
  assert.equal(downloading, 1);
  assert.deepEqual(binPieces(unpacked, 2.9).bins.map(({ start, end }) => [start, end]), [[0, 2], [2, 5]]);
});

test('piece bins prioritize downloading, tint mixed bins and reserve skipped for wholly skipped bins', () => {
  const unpacked = unpackPieceMap(map(12, 0x15, 0x3f, 0x9b));
  const { bins, verified, downloading } = binPieces(unpacked, 6);
  assert.deepEqual(bins.map(({ state, have, down, fraction }) => [state, have, down, fraction]), [
    [1, 2, 0, 1],   // both have
    [0, 1, 0, 0.5], // have and missing
    [3, 0, 0, 0],   // both skipped
    [0, 0, 0, 0],   // skipped and missing
    [2, 0, 1, 0],   // skipped and downloading
    [2, 1, 1, 0.5], // have and downloading
  ]);
  assert.equal(verified, 4);
  assert.equal(downloading, 2);
});

test('piece map rejects invalid base64, out-of-bounds counts and nonzero padding bits', () => {
  assert.equal(unpackPieceMap({ piece_count: 4, packed: '!!!!' }), null);
  assert.equal(unpackPieceMap(map(2_097_153)), null);
  assert.equal(unpackPieceMap(map(5, 0xe4)), null);
  assert.equal(unpackPieceMap(map(5, 0xe4, 0x05)), null);
  assert.equal(unpackPieceMap(map(9, 0xe4, 0x01)), null);
  assert.deepEqual(binPieces(unpackPieceMap(map(0)), 10), { bins: [], verified: 0, downloading: 0 });
});
