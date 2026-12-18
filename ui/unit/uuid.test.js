import { test } from 'node:test';
import assert from 'node:assert/strict';

import { base64ToUuid, payloadIdFromInput, uuidToBase64 } from '../src/lib/uuid.js';

const UUID = '0189f7c2-4b1e-7abc-8def-0123456789ab';
const STD = Buffer.from(UUID.replace(/-/g, ''), 'hex').toString('base64');

test('uuidToBase64 gives unpadded URL-safe base64 of the 16 bytes', () => {
  const b64 = uuidToBase64(UUID);
  assert.equal(b64, STD.replace(/\+/g, '-').replace(/\//g, '_').replace(/=+$/, ''));
  assert.doesNotMatch(b64, /[+/=]/);
});

test('base64ToUuid reads standard, URL-safe, padded and unpadded ids', () => {
  assert.equal(base64ToUuid(STD), UUID);
  assert.equal(base64ToUuid(STD.replace(/=+$/, '')), UUID);
  assert.equal(base64ToUuid(uuidToBase64(UUID)), UUID);
});

test('an id whose base64 has + and / survives the round trip', () => {
  const uuid = 'fbffbfff-fbff-bfff-fbff-bffffbffbfff';
  const std = Buffer.from(uuid.replace(/-/g, ''), 'hex').toString('base64');
  assert.match(std, /[+/]/);
  assert.equal(base64ToUuid(uuidToBase64(uuid)), uuid);
  assert.equal(base64ToUuid(std), uuid);
});

test('payloadIdFromInput turns a UUID into the base64 a request body carries', () => {
  assert.equal(payloadIdFromInput(UUID), STD);
  assert.equal(payloadIdFromInput(`  ${UUID.toUpperCase()}  `), STD);
});

test('payloadIdFromInput takes base64 of 16 bytes in any spelling', () => {
  assert.equal(payloadIdFromInput(STD), STD);
  assert.equal(payloadIdFromInput(STD.replace(/=+$/, '')), STD);
  assert.equal(payloadIdFromInput(uuidToBase64(UUID)), STD);
});

test('payloadIdFromInput refuses what is not a payload id', () => {
  for (const bad of ['', '   ', 'hello', 'not base64!', UUID.slice(0, 35), Buffer.alloc(15).toString('base64'),
    Buffer.alloc(17).toString('base64'), `${UUID}0`]) {
    assert.equal(payloadIdFromInput(bad), null, JSON.stringify(bad));
  }
});
