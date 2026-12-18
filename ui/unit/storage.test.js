import { beforeEach, test } from 'node:test';
import assert from 'node:assert/strict';

import { load, loadJSON, save } from '../src/lib/storage.js';

function fakeStorage() {
  const m = new Map();
  return {
    getItem: (k) => (m.has(k) ? m.get(k) : null),
    setItem: (k, v) => { m.set(k, String(v)); },
    removeItem: (k) => { m.delete(k); },
  };
}

beforeEach(() => { globalThis.localStorage = fakeStorage(); });

test('load returns what save stored, and the fallback for a missing key', () => {
  assert.equal(load('k'), '');
  assert.equal(load('k', 'dark'), 'dark');
  save('k', 'light');
  assert.equal(load('k', 'dark'), 'light');
});

test('loadJSON returns the fallback for a value that does not parse or fails the check', () => {
  save('list', '[{"namespace":"a","name":"b"}]');
  assert.deepEqual(loadJSON('list', [], Array.isArray), [{ namespace: 'a', name: 'b' }]);

  save('list', '{not json');
  assert.deepEqual(loadJSON('list', [], Array.isArray), []);

  save('list', '{"a":1}');
  assert.deepEqual(loadJSON('list', [], Array.isArray), []);

  assert.deepEqual(loadJSON('absent', { x: 1 }), { x: 1 });
});

test('storage that throws stops nothing', () => {
  const boom = () => { throw new Error('SecurityError'); };
  globalThis.localStorage = { getItem: boom, setItem: boom, removeItem: boom };
  assert.equal(load('k', 'fallback'), 'fallback');
  assert.doesNotThrow(() => save('k', 'v'));
  assert.deepEqual(loadJSON('k', []), []);
});
