export function uuidToBase64(uuid) {
  const hex = uuid.replace(/-/g, '');
  const bytes = new Uint8Array(hex.match(/.{1,2}/g).map((b) => parseInt(b, 16)));
  let raw = '';
  bytes.forEach((b) => (raw += String.fromCharCode(b)));
  return btoa(raw).replace(/\+/g, '-').replace(/\//g, '_').replace(/=+$/, '');
}

export function base64ToUuid(input) {
  const b64 = input.replace(/-/g, '+').replace(/_/g, '/');
  const raw = atob(b64.padEnd(Math.ceil(b64.length / 4) * 4, '='));
  const hex = Array.from(raw)
    .map((c) => c.charCodeAt(0).toString(16).padStart(2, '0'))
    .join('');
  return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`;
}

const UUID_RE = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

/** A payload id as someone types it, a UUID or base64 of 16 bytes, as the
 *  standard base64 a JSON request body carries. Null for anything else.
 *
 *  The gateway turns a UUID into base64 in a URL, not in a body, and a UUID
 *  happens to be valid URL-safe base64 of 27 bytes: sent as typed, the server
 *  refused it as "not 16 bytes". */
export function payloadIdFromInput(text) {
  const s = (text || '').trim();
  let raw;
  try {
    if (UUID_RE.test(s)) {
      raw = atob(uuidToBase64(s).replace(/-/g, '+').replace(/_/g, '/'));
    } else {
      const b64 = s.replace(/-/g, '+').replace(/_/g, '/').replace(/=+$/, '');
      if (!/^[A-Za-z0-9+/]+$/.test(b64)) return null;
      raw = atob(b64);
    }
  } catch {
    return null;
  }
  return raw.length === 16 ? btoa(raw) : null;
}
