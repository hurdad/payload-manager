import { test } from 'node:test';
import assert from 'node:assert/strict';

import { fmtBytes } from '../src/lib/fmt.js';

test('fmtBytes', () => {
  assert.equal(fmtBytes(0), '0 B');
  assert.equal(fmtBytes(undefined), '0 B');
  assert.equal(fmtBytes('0'), '0 B');
  assert.equal(fmtBytes(512), '512 B');
  assert.equal(fmtBytes(1024), '1.0 KB');
  assert.equal(fmtBytes('1536'), '1.5 KB'); // uint64 arrives as a string
  assert.equal(fmtBytes(1024 ** 3), '1.0 GB');
  assert.equal(fmtBytes(5 * 1024 ** 4), '5.0 TB');
  assert.equal(fmtBytes(3000 * 1024 ** 4), '3000.0 TB'); // no unit above TB
});
