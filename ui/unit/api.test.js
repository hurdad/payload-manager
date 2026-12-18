import { beforeEach, test } from 'node:test';
import assert from 'node:assert/strict';

// api.js reads the token from sessionStorage when it is loaded.
const session = new Map();
globalThis.sessionStorage = {
  getItem: (k) => (session.has(k) ? session.get(k) : null),
  setItem: (k, v) => { session.set(k, String(v)); },
  removeItem: (k) => { session.delete(k); },
};

const { api, base64FromUtf8, filenameFromDisposition, getAuthToken, setAuthToken, toURLSafe, utf8FromBase64 } =
  await import('../src/lib/api.js');

let calls;

/** Answers every fetch with `body`, and records the calls. */
function answer(body, { status = 200, headers = {}, text = false } = {}) {
  calls = [];
  globalThis.fetch = async (url, options = {}) => {
    calls.push({ url, options });
    return new Response(text ? body : JSON.stringify(body), { status, headers });
  };
}

beforeEach(() => { setAuthToken(''); answer({}); });

test('toURLSafe swaps + and / and keeps the padding', () => {
  assert.equal(toURLSafe('ab+/cd=='), 'ab-_cd==');
});

test('metadata text is base64 of its UTF-8, both ways', () => {
  assert.equal(base64FromUtf8('café'), 'Y2Fmw6k=');
  for (const s of ['', 'plain', 'café', '— “quoted”', '日本語', '😀', 'x'.repeat(100_000)]) {
    assert.equal(utf8FromBase64(base64FromUtf8(s)), s);
  }
});

test('filenameFromDisposition', () => {
  assert.equal(filenameFromDisposition('attachment; filename="payload-1.bin"'), 'payload-1.bin');
  assert.equal(filenameFromDisposition('attachment; filename=plain.bin'), 'plain.bin');
  assert.equal(filenameFromDisposition(null), '');
  assert.equal(filenameFromDisposition('inline'), '');
});

test('the token is trimmed, kept for the tab, and sent on every call', async () => {
  setAuthToken('  secret  ');
  assert.equal(getAuthToken(), 'secret');
  assert.equal(session.get('pm-ui-token'), 'secret');

  await api.stats();
  assert.equal(calls[0].options.headers.Authorization, 'Bearer secret');

  setAuthToken('');
  assert.equal(session.has('pm-ui-token'), false);
  await api.stats();
  assert.equal('Authorization' in calls[1].options.headers, false);
});

test('a download carries the token too', async () => {
  setAuthToken('secret');
  answer('bytes', { text: true, headers: { 'Content-Disposition': 'attachment; filename="p.bin"' } });
  const { blob, filename } = await api.download('ab+/cd==');
  assert.equal(calls[0].url, '/v1/payloads/ab-_cd==/download');
  assert.equal(calls[0].options.headers.Authorization, 'Bearer secret');
  assert.equal(filename, 'p.bin');
  assert.equal(await blob.text(), 'bytes');
});

test('listPayloads sends only what differs from the defaults', async () => {
  answer({ payloads: [], totalCount: 0, nextPageToken: '' }, { headers: { Date: 'Thu, 17 Dec 2026 12:00:00 GMT' } });
  const res = await api.listPayloads();
  assert.equal(calls[0].url, '/v1/payloads');
  assert.equal(res.serverNow, Date.parse('2026-12-17T12:00:00Z'));

  await api.listPayloads('TIER_RAM', 20, 'cursor', { app: 'a b', env: 'x' });
  const q = new URL(calls[1].url, 'http://x').searchParams;
  assert.equal(q.get('tierFilter'), 'TIER_RAM');
  assert.equal(q.get('pageSize'), '20');
  assert.equal(q.get('pageToken'), 'cursor');
  assert.equal(q.get('labelSelector[app]'), 'a b');
  assert.equal(q.get('labelSelector[env]'), 'x');
});

test('lineage asks for the parents unless told otherwise', async () => {
  await api.lineage('id');
  assert.match(calls[0].url, /upstream=true/);
  await api.lineage('id', false, 1);
  assert.match(calls[1].url, /upstream=false&maxDepth=1/);
});

test('stream names are escaped in the path', async () => {
  await api.readStream('a/b', 'c d', 5, 20);
  assert.equal(calls[0].url, '/v1/streams/a%2Fb/c%20d/entries?startOffset=5&maxEntries=20');
});

test('an error carries the server message, plain text or JSON', async () => {
  answer({ message: 'payload not found' }, { status: 404 });
  await assert.rejects(api.stats(), /payload not found/);

  answer('lease refused', { status: 409, text: true });
  await assert.rejects(api.download('id'), /lease refused/);

  answer('', { status: 500, text: true });
  await assert.rejects(api.stats(), /HTTP 500/);
});

test('a 401 says whether a token was sent', async () => {
  answer({ message: 'x' }, { status: 401 });
  await assert.rejects(api.stats(), /requires a token/);
  setAuthToken('t');
  await assert.rejects(api.stats(), /token was rejected/);
});

test('spill fails when the server reports a result that is not ok', async () => {
  answer({ results: [{ ok: true }, { ok: false, errorMessage: 'no cold tier' }] });
  await assert.rejects(api.spill(['a', 'b'], 'TIER_DISK_COLD'), /no cold tier/);
  const body = JSON.parse(calls[0].options.body);
  assert.deepEqual(body.ids, [{ value: 'a' }, { value: 'b' }]);
  assert.equal(body.targetTier, 'TIER_DISK_COLD');

  answer({ results: [{ ok: true }] });
  await api.spill(['a']);
  assert.equal('targetTier' in JSON.parse(calls[0].options.body), false);
});

test('a 204 resolves to null', async () => {
  globalThis.fetch = async () => new Response(null, { status: 204 });
  assert.equal(await api.unpin('id'), null);
});
