// localStorage, guarded. It throws outright when site data is blocked, and a
// value written by an older version (or by hand) may not parse: neither may
// stop a page from loading.

export function load(key, fallback = '') {
  try {
    const v = localStorage.getItem(key);
    return v === null ? fallback : v;
  } catch {
    return fallback;
  }
}

export function save(key, value) {
  try {
    localStorage.setItem(key, value);
  } catch {
    // Not kept; the setting still holds for this page.
  }
}

/** A stored JSON value, or `fallback` when it is missing, unreadable or fails `ok`. */
export function loadJSON(key, fallback, ok = () => true) {
  try {
    const v = JSON.parse(load(key, ''));
    return ok(v) ? v : fallback;
  } catch {
    return fallback;
  }
}
