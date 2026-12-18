import { readFileSync } from 'node:fs';
import { test, expect } from '@playwright/test';
import { acquireLease, addLineage, createPayload, deletePayload, listPayloads, releaseLease } from './helpers/api.js';

let testPayloadId: string;

/** The canonical UUID of an id as the API returns it (base64 of 16 bytes). */
function base64ToUuid(b64: string): string {
  const hex = Buffer.from(b64.replace(/-/g, '+').replace(/_/g, '/'), 'base64').toString('hex');
  return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`;
}

test.describe('Payloads page', () => {
  test.beforeAll(async () => {
    const p = await createPayload(64);
    testPayloadId = p.raw;
  });

  test.afterAll(async () => {
    if (testPayloadId) await deletePayload(testPayloadId);
  });

  test.beforeEach(async ({ page }) => {
    await page.goto('/');
    await expect(page.locator('h2')).toHaveText('Payloads');
  });

  // ── List ────────────────────────────────────────────────────────────

  test('displays the payload table with correct columns', async ({ page }) => {
    const headers = page.locator('table thead th');
    await expect(headers).toHaveCount(8);
    for (const col of ['UUID', 'Tier', 'State', 'Size', 'Age', 'Leases', 'Labels', 'Actions']) {
      await expect(page.locator('table thead', { hasText: col })).toBeVisible();
    }
  });

  test('shows at least one payload row', async ({ page }) => {
    await expect(page.locator('table tbody tr.payload-row').first()).toBeVisible();
  });

  test('UUID column shows UUID-formatted strings', async ({ page }) => {
    const firstUUID = await page.locator('td.uuid-cell').first().textContent();
    expect(firstUUID).toMatch(
      /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i
    );
  });

  test('tier badges are visible', async ({ page }) => {
    const badge = page.locator('table tbody .badge').first();
    await expect(badge).toBeVisible();
    const text = await badge.textContent();
    expect(['GPU', 'RAM', 'Disk', 'Object']).toContain(text?.trim());
  });

  test('refresh button reloads list', async ({ page }) => {
    await page.locator('button[title="Refresh"]').click();
    await expect(page.locator('.error-msg')).toHaveCount(0);
    await expect(page.locator('table tbody tr.payload-row').first()).toBeVisible();
  });

  test('payload count line is shown', async ({ page }) => {
    await expect(page.locator('.count-line')).toBeVisible();
    const text = await page.locator('.count-line').textContent();
    expect(text).toMatch(/payload/);
  });

  // ── Tier filter ──────────────────────────────────────────────────────

  test('All filter shows payloads', async ({ page }) => {
    await page.locator('.tier-tab', { hasText: 'All' }).click();
    await expect(page.locator('table tbody tr.payload-row').first()).toBeVisible();
  });

  test('tier filter tabs are all present', async ({ page }) => {
    for (const tier of ['All', 'GPU', 'RAM', 'Hot', 'Cold', 'Object']) {
      await expect(page.locator('.tier-tab', { hasText: tier })).toBeVisible();
    }
  });

  test('RAM filter shows only RAM payloads or empty message', async ({ page }) => {
    await page.locator('.tier-tab', { hasText: 'RAM' }).click();
    await page.waitForTimeout(500);
    const rows = page.locator('table tbody tr.payload-row');
    const empty = page.locator('p.muted', { hasText: 'No payloads found' });
    const count = await rows.count();
    if (count > 0) {
      const badge = await rows.first().locator('.badge').first().textContent();
      expect(badge?.trim()).toBe('RAM');
    } else {
      await expect(empty).toBeVisible();
    }
  });

  test('active tier tab is highlighted', async ({ page }) => {
    const ramTab = page.locator('.tier-tab', { hasText: 'RAM' });
    await ramTab.click();
    await expect(ramTab).toHaveClass(/active/);
    // reset
    await page.locator('.tier-tab', { hasText: 'All' }).click();
  });

  // ── Detail panel ─────────────────────────────────────────────────────

  test('clicking a row expands the detail panel', async ({ page }) => {
    await page.locator('table tbody tr.payload-row').first().click();
    await expect(page.locator('.detail-panel')).toBeVisible();
  });

  test('detail panel shows snapshot, lineage, metadata tabs', async ({ page }) => {
    await page.locator('table tbody tr.payload-row').first().click();
    for (const tab of ['snapshot', 'lineage', 'metadata', 'labels']) {
      await expect(page.locator('.detail-tab', { hasText: tab })).toBeVisible();
    }
  });

  test('snapshot tab shows placement fields', async ({ page }) => {
    await page.locator('table tbody tr.payload-row').first().click();
    await expect(page.locator('.detail-tab', { hasText: 'snapshot' })).toHaveClass(/active/);
    await expect(page.locator('.kv', { hasText: 'Payload ID' })).toBeVisible();
    await expect(page.locator('.kv', { hasText: 'Current Tier' })).toBeVisible();
    await expect(page.locator('.kv', { hasText: 'Size' })).toBeVisible();
  });

  test('lineage tab loads without error', async ({ page }) => {
    await page.locator('table tbody tr.payload-row').first().click();
    await page.locator('.detail-tab', { hasText: 'lineage' }).click();
    await expect(page.locator('.detail-panel .error-msg')).toHaveCount(0);
    // Either shows table or "No lineage edges" message — wait for content to load
    await expect(
      page.locator('.detail-panel table').or(page.locator('.detail-panel p.muted'))
    ).toBeVisible({ timeout: 8000 });
  });

  test('metadata tab shows editor', async ({ page }) => {
    await page.locator('table tbody tr.payload-row').first().click();
    await page.locator('.detail-tab', { hasText: 'metadata' }).click();
    await expect(page.locator('.meta-editor')).toBeVisible();
    await expect(page.locator('textarea')).toBeVisible();
    await expect(page.locator('button', { hasText: 'Update Metadata' })).toBeVisible();
    await expect(page.locator('button', { hasText: 'Append Event' })).toBeVisible();
  });

  test('metadata update saves successfully', async ({ page }) => {
    await page.locator('table tbody tr.payload-row').first().click();
    await page.locator('.detail-tab', { hasText: 'metadata' }).click();
    await page.locator('textarea').fill('{"test":"playwright"}');
    await page.locator('button', { hasText: 'Update Metadata' }).click();
    await expect(page.locator('.meta-editor .success-msg, .meta-editor [class*="success"]')).toBeVisible({ timeout: 5000 });
  });

  test('metadata append event saves successfully', async ({ page }) => {
    await page.locator('table tbody tr.payload-row').first().click();
    await page.locator('.detail-tab', { hasText: 'metadata' }).click();
    await page.locator('textarea').fill('{"event":"test"}');
    await page.locator('button', { hasText: 'Append Event' }).click();
    await expect(page.locator('.meta-editor .success-msg, .meta-editor [class*="success"]')).toBeVisible({ timeout: 5000 });
  });

  test('clicking selected row collapses the detail panel', async ({ page }) => {
    const row = page.locator('table tbody tr.payload-row').first();
    await row.click();
    await expect(page.locator('.detail-panel')).toBeVisible();
    await row.click();
    await expect(page.locator('.detail-panel')).toHaveCount(0);
  });

  // ── Actions ───────────────────────────────────────────────────────────

  test('download button is present for each row', async ({ page }) => {
    const rows = page.locator('table tbody tr.payload-row');
    const buttons = page.locator('button.action-btn[data-action="download"]');
    await expect(buttons.first()).toBeVisible();
    expect(await buttons.count()).toBe(await rows.count());
    // Downloads have not spilled since 0.3.0; the tooltip said they would.
    for (const title of await buttons.evaluateAll(els => els.map(e => e.getAttribute('title') ?? ''))) {
      expect(title).not.toMatch(/will spill/i);
    }
    // A link cannot carry the bearer token, so there must be none.
    await expect(page.locator('a[href*="/download"]')).toHaveCount(0);
  });

  test('download sends the bearer token and saves the file', async ({ page }) => {
    // The control used to be <a href target="_blank">, which the browser
    // requests with no Authorization header: with auth on, every other action
    // worked and this one answered 401. This stack has auth off, so what is
    // checked is the request the button makes.
    const p = await createPayload(8);
    try {
      await page.evaluate(() => sessionStorage.setItem('pm-ui-token', 'e2e-download-token'));
      await page.reload();
      await expect(page.locator('h2')).toHaveText('Payloads');

      const row = page.locator('table tbody tr.payload-row', { hasText: base64ToUuid(p.raw) });
      await expect(row).toBeVisible();

      const [request, download] = await Promise.all([
        page.waitForRequest(r => r.url().includes('/download')),
        page.waitForEvent('download'),
        row.locator('button.action-btn[data-action="download"]').click(),
      ]);
      expect(new URL(request.url()).pathname).toBe(`/v1/payloads/${p.urlSafe}/download`);
      expect(request.headers()['authorization']).toBe('Bearer e2e-download-token');
      expect(download.suggestedFilename()).toBe(`payload-${base64ToUuid(p.raw)}.bin`);
      const path = await download.path();
      expect(path).toBeTruthy();
      expect(readFileSync(path!).length).toBe(8);
    } finally {
      await page.evaluate(() => sessionStorage.removeItem('pm-ui-token'));
      await deletePayload(p.raw);
    }
  });

  test('a refused download shows the reason in the row', async ({ page }) => {
    // The link opened the error as a bare page in a new tab. Now it is
    // reported where every other action reports.
    const row = page.locator('table tbody tr.payload-row', { hasText: base64ToUuid(testPayloadId) });
    await page.route('**/v1/payloads/*/download', route =>
      route.fulfill({ status: 401, contentType: 'text/plain', body: 'unauthenticated' }));
    await row.locator('button.action-btn[data-action="download"]').click();
    await expect(row.locator('.action-status.err')).toContainText('Not authorized');
    await page.unroute('**/v1/payloads/*/download');
  });

  test('prefetch is offered for a disk payload and not for one in RAM', async ({ page }) => {
    const onDisk = await createPayload(8, 'TIER_DISK_HOT');
    const inRam = await createPayload(8, 'TIER_RAM');
    try {
      await page.reload();
      const diskRow = page.locator('tr.payload-row', { hasText: base64ToUuid(onDisk.raw) });
      const ramRow = page.locator('tr.payload-row', { hasText: base64ToUuid(inRam.raw) });
      await expect(ramRow).toBeVisible();
      await expect(ramRow.locator('button[title="Prefetch to RAM"]')).toHaveCount(0);

      await diskRow.locator('button[title="Prefetch to RAM"]').click();
      await expect(diskRow.locator('.action-status.ok')).toBeVisible({ timeout: 8000 });
    } finally {
      await deletePayload(onDisk.raw);
      await deletePayload(inRam.raw);
    }
  });

  // ── What the list says about a payload ───────────────────────────────
  //
  // These four read fields of the API's answers. The UI read names the API
  // never sent (activeLeaseCount, noEvict, parentId), every one of them
  // undefined, and showed 0, "not pinned" and "—" for everything.

  test('the Leases column counts a held lease', async ({ page }) => {
    const p = await createPayload(8, 'TIER_RAM');
    const lease = await acquireLease(p.raw);
    try {
      await page.reload();
      const row = page.locator('tr.payload-row', { hasText: base64ToUuid(p.raw) });
      await expect(row.getByTestId('lease-count')).toHaveText('1');
      await row.click();
      await expect(page.locator('.kv', { hasText: 'Active Leases' }).locator('.kv-val')).toHaveText('1');
    } finally {
      await releaseLease(lease);
      await deletePayload(p.raw);
    }
  });

  test('a pinned payload shows Unpin, and unpinning brings Pin back', async ({ page }) => {
    const p = await createPayload(8, 'TIER_RAM');
    try {
      await page.reload();
      const row = page.locator('tr.payload-row', { hasText: base64ToUuid(p.raw) });
      await row.locator('button[title="Pin"]').click();
      await expect(row.locator('button[title="Unpin"]')).toBeVisible();
      await expect(row.locator('button[title="Pin"]')).toHaveCount(0);

      // The list says so by itself, not only this page's memory of the click.
      await page.reload();
      await expect(row.locator('button[title="Unpin"]')).toBeVisible();
      await row.click();
      await expect(page.locator('.kv', { hasText: 'Pinned' }).locator('.kv-val')).toHaveText('Yes');

      await row.locator('button[title="Unpin"]').click();
      await expect(row.locator('button[title="Pin"]')).toBeVisible();
    } finally {
      await deletePayload(p.raw);
    }
  });

  test('the lineage tab names the parents of a payload', async ({ page }) => {
    const parent = await createPayload(8, 'TIER_RAM');
    const child = await createPayload(8, 'TIER_RAM');
    await addLineage(child.raw, parent.raw, 'resample', 'input');
    try {
      await page.reload();
      await page.locator('tr.payload-row', { hasText: base64ToUuid(child.raw) }).click();
      await page.locator('.detail-tab', { hasText: 'lineage' }).click();
      const table = page.getByTestId('lineage-table');
      await expect(table.locator('tbody tr')).toHaveCount(1);
      await expect(table.locator('tbody td').nth(0)).toHaveText(base64ToUuid(parent.raw));
      await expect(table.locator('tbody td').nth(1)).toHaveText('resample');
      await expect(table.locator('tbody td').nth(2)).toHaveText('input');
      await expect(page.getByTestId('lineage-children')).toHaveCount(0);

      // The parent has no parents, and is told it has children.
      await page.locator('tr.payload-row', { hasText: base64ToUuid(parent.raw) }).click();
      await page.locator('.detail-tab', { hasText: 'lineage' }).click();
      await expect(page.locator('.detail-panel p.muted', { hasText: 'No lineage edges' })).toBeVisible();
      await expect(page.getByTestId('lineage-children')).toBeVisible();
    } finally {
      await deletePayload(child.raw);
      await deletePayload(parent.raw);
    }
  });

  test('metadata that is not JSON is refused before it is sent', async ({ page }) => {
    let sent = 0;
    await page.route('**/metadata', (route) => { sent += 1; return route.continue(); });
    await page.locator('table tbody tr.payload-row').first().click();
    await page.locator('.detail-tab', { hasText: 'metadata' }).click();
    await page.locator('#meta-raw').fill('not json');
    await page.locator('button', { hasText: 'Update Metadata' }).click();
    await expect(page.locator('.detail-panel .error-msg')).toContainText('not JSON');
    expect(sent).toBe(0);

    await page.locator('#meta-raw').fill('{"a": 1}');
    await page.locator('button', { hasText: 'Update Metadata' }).click();
    await expect(page.locator('.detail-panel .success-msg')).toHaveText('Saved');
    expect(sent).toBe(1);
  });

  test('deleting a payload with a lease says that a reader loses it', async ({ page }) => {
    const p = await createPayload(8, 'TIER_RAM');
    const lease = await acquireLease(p.raw);
    try {
      await page.reload();
      const row = page.locator('tr.payload-row', { hasText: base64ToUuid(p.raw) });
      await expect(row.getByTestId('lease-count')).toHaveText('1');
      let asked = '';
      page.once('dialog', (d) => { asked = d.message(); return d.dismiss(); });
      await row.locator('button[title="Delete"]').click();
      expect(asked).toContain('1 active lease');
      await expect(row).toBeVisible(); // dismissed: still there
    } finally {
      await releaseLease(lease);
      await deletePayload(p.raw);
    }
  });

  // Labels and Actions were one column, the buttons under the chips, and the
  // Actions heading stood over nothing.
  test('the action buttons are in the Actions column, beside the labels', async ({ page }) => {
    const p = await createPayload(8, 'TIER_RAM', { app: 'layout' });
    try {
      await page.reload();
      const row = page.locator('tr.payload-row', { hasText: base64ToUuid(p.raw) });
      const chip = await row.locator('.label-chip').first().boundingBox();
      const del = await row.locator('button[title="Delete"]').boundingBox();
      const head = await page.locator('thead th', { hasText: 'Actions' }).boundingBox();
      expect(del!.x).toBeGreaterThan(chip!.x + chip!.width);
      expect(Math.abs(del!.y - chip!.y)).toBeLessThan(chip!.height); // one line
      expect(del!.x).toBeGreaterThanOrEqual(head!.x);
    } finally {
      await deletePayload(p.raw);
    }
  });

  test('a payload made just now has an age', async ({ page }) => {
    const p = await createPayload(8, 'TIER_RAM');
    try {
      await page.reload();
      const row = page.locator('tr.payload-row', { hasText: base64ToUuid(p.raw) });
      await expect(row.locator('td').nth(4)).toHaveText(/^\d+s$/);
    } finally {
      await deletePayload(p.raw);
    }
  });

  test('a row opens from the keyboard', async ({ page }) => {
    const row = page.locator('table tbody tr.payload-row').first();
    await row.focus();
    await page.keyboard.press('Enter');
    await expect(page.locator('.detail-panel')).toBeVisible();
  });

  // The poll and a click overlap; the answer to the older request must not
  // replace the newer one's rows.
  test('a slow answer to an older request does not replace a newer one', async ({ page }) => {
    const row = (n: number) => ({
      id: { value: Buffer.from(n.toString(16).padStart(32, '0'), 'hex').toString('base64') },
      tier: 'TIER_RAM', state: 'PAYLOAD_STATE_ACTIVE', sizeBytes: '8', createdAtMs: String(Date.now()),
      expiresAtMs: '0', activeLeases: 0, pinned: false, labels: {},
    });
    let release: () => void = () => {};
    const held = new Promise<void>((r) => { release = r; });
    await page.route('**/v1/payloads?*', async (route) => {
      const hot = route.request().url().includes('TIER_DISK_HOT');
      if (!hot) await held; // the RAM request answers last
      await route.fulfill({ json: { payloads: [row(hot ? 2 : 1)], totalCount: 1, nextPageToken: '' } });
    });
    await page.locator('.tier-tab', { hasText: 'RAM' }).click();
    await page.locator('.tier-tab', { hasText: 'Hot' }).click();
    await expect(page.locator('tr.payload-row')).toHaveCount(1);
    await expect(page.locator('tr.payload-row .uuid-cell')).toContainText('000000000002');
    release();
    await page.waitForTimeout(500);
    await expect(page.locator('tr.payload-row .uuid-cell')).toContainText('000000000002');
    await page.unrouteAll({ behavior: 'ignoreErrors' });
    await page.locator('.tier-tab', { hasText: 'All' }).click();
  });

  test('spill action moves a RAM payload to disk', async ({ page }) => {
    // Create a fresh RAM payload to guarantee it's in a spillable state
    const p = await createPayload(8, 'TIER_RAM');
    // Convert base64 ID to UUID so we can locate this specific row
    const hex = Buffer.from(p.raw, 'base64').toString('hex');
    const uuid = [hex.slice(0,8), hex.slice(8,12), hex.slice(12,16), hex.slice(16,20), hex.slice(20,32)].join('-');

    await page.reload();
    await expect(page.locator('table tbody tr.payload-row').first()).toBeVisible({ timeout: 8000 });

    const payloadRow = page.locator('table tbody tr.payload-row').filter({
      has: page.locator(`td.uuid-cell[title="${uuid}"]`),
    });
    // The button was looked up as "Spill to Disk", a title no tier has had
    // since the disk tier became Hot and Cold, and the test skipped itself
    // when it found none: it had not run since.
    try {
      await payloadRow.locator('button.action-btn[title="Spill to Hot"]').click();
      await expect(payloadRow.locator('.action-status.ok')).toBeVisible({ timeout: 15000 });
      await expect(payloadRow.locator('.badge').first()).toHaveText('Hot');
    } finally {
      await deletePayload(p.raw);
    }
  });

  test('promote action moves a disk payload to RAM', async ({ page }) => {
    // Create a fresh RAM payload, spill it to disk via API, then promote it back via UI
    const p = await createPayload(8, 'TIER_RAM');
    const spillResp = await page.request.post('/v1/payloads/spill', {
      data: { ids: [{ value: p.raw }], policy: 'SPILL_POLICY_BLOCKING', fsync: true },
    });
    if (!spillResp.ok()) {
      await deletePayload(p.raw);
      test.skip();
      return;
    }
    const hex = Buffer.from(p.raw, 'base64').toString('hex');
    const uuid = [hex.slice(0,8), hex.slice(8,12), hex.slice(12,16), hex.slice(16,20), hex.slice(20,32)].join('-');

    await page.reload();
    await expect(page.locator('table tbody tr.payload-row').first()).toBeVisible({ timeout: 8000 });

    const payloadRow = page.locator('table tbody tr.payload-row').filter({
      has: page.locator(`td.uuid-cell[title="${uuid}"]`),
    });
    const promoteBtn = payloadRow.locator('button.action-btn[title="Promote to RAM"]');
    if (await promoteBtn.count() === 0) {
      await deletePayload(p.raw);
      test.skip();
      return;
    }
    await promoteBtn.click();
    await expect(payloadRow.locator('.action-status.ok')).toBeVisible({ timeout: 15000 });
    await deletePayload(p.raw);
  });

  test('delete action removes a payload (with confirmation)', async ({ page }) => {
    // Create a dedicated payload for deletion
    await createPayload(8);
    await page.reload();

    const rows = page.locator('table tbody tr.payload-row');
    const countBefore = await rows.count();
    expect(countBefore).toBeGreaterThan(0);

    // Accept the confirm dialog
    page.once('dialog', dialog => dialog.accept());
    await rows.first().locator('button.action-btn[title="Delete"]').click();
    // Refresh runs after delete — row count should decrease
    await expect(rows).toHaveCount(countBefore - 1, { timeout: 8000 });
  });

  test('download a disk payload returns a file', async ({ page }) => {
    // Create a fresh committed RAM payload and spill it to disk
    const p = await createPayload(8);
    const spillResp = await page.request.post('/v1/payloads/spill', {
      data: { ids: [{ value: p.raw }], policy: 'SPILL_POLICY_BLOCKING', fsync: true },
    });
    if (spillResp.status() !== 200) {
      await deletePayload(p.raw);
      test.skip();
      return;
    }
    // Download directly via API request (avoids target="_blank" popup complexity)
    const response = await page.request.get(`/v1/payloads/${p.urlSafe}/download`);
    expect(response.status()).toBe(200);
    const contentDisposition = response.headers()['content-disposition'] ?? '';
    expect(contentDisposition).toContain('attachment');
    expect(contentDisposition).toMatch(/payload-.+\.bin/);
    await deletePayload(p.raw);
  });

  test('download a RAM payload serves it from RAM and leaves it there', async ({ page }) => {
    // A GET used to spill RAM payloads to disk first, so any link preview or
    // crawler hitting the URL evicted hot data.
    const p = await createPayload(8);
    try {
      const response = await page.request.get(`/v1/payloads/${p.urlSafe}/download`);
      expect(response.status()).toBe(200);
      expect((await response.body()).length).toBe(8);
      expect(response.headers()['content-disposition'] ?? '').toMatch(/payload-.+\.bin/);

      const snap = await (await page.request.get(`/v1/payloads/${p.urlSafe}/snapshot`)).json();
      expect(snap?.payloadDescriptor?.tier).toBe('TIER_RAM');
    } finally {
      await deletePayload(p.raw);
    }
  });

  // ── GPU tier ──────────────────────────────────────────────────────────

  test('GPU filter tab shows GPU payloads or empty message', async ({ page }) => {
    await page.locator('.tier-tab', { hasText: 'GPU' }).click();
    await page.waitForTimeout(500);
    const rows = page.locator('table tbody tr.payload-row');
    const empty = page.locator('p.muted', { hasText: 'No payloads found' });
    const count = await rows.count();
    if (count > 0) {
      const badge = await rows.first().locator('.badge').first().textContent();
      expect(badge?.trim()).toBe('GPU');
    } else {
      await expect(empty).toBeVisible();
    }
    // reset
    await page.locator('.tier-tab', { hasText: 'All' }).click();
  });

  test('GPU payload allocates and appears in list', async ({ page }) => {
    let p: Awaited<ReturnType<typeof createPayload>>;
    try {
      p = await createPayload(8, 'TIER_GPU');
    } catch {
      test.skip(); // GPU not available in this environment
      return;
    }
    // Verify the payload actually landed in GPU tier (non-CUDA builds fall back to RAM)
    const snapResp = await page.request.get(`/v1/payloads/${p.urlSafe}/snapshot`);
    if (snapResp.status() === 200) {
      const snap = await snapResp.json();
      if (snap?.payloadDescriptor?.tier !== 'TIER_GPU') {
        await deletePayload(p.raw);
        test.skip();
        return;
      }
    }
    await page.reload();
    // Wait for initial list to load before switching to GPU tab
    await expect(page.locator('table tbody tr.payload-row').first()).toBeVisible({ timeout: 8000 });

    await page.locator('.tier-tab', { hasText: 'GPU' }).click();
    // Wait for a GPU-badged row specifically — the unfiltered list may still be visible during refresh
    await expect(page.locator('table tbody tr.payload-row').first().locator('.badge', { hasText: 'GPU' })).toBeVisible({ timeout: 8000 });

    await deletePayload(p.raw);
  });

  test('download a GPU payload is refused until it is explicitly spilled', async ({ page }) => {
    let p: Awaited<ReturnType<typeof createPayload>>;
    try {
      p = await createPayload(8, 'TIER_GPU');
    } catch {
      test.skip(); // GPU not available in this environment
      return;
    }

    // Verify GPU payload is readable (requires real GPU hardware for a committed state)
    const snapResp = await page.request.get(`/v1/payloads/${p.urlSafe}/snapshot`);
    if (snapResp.status() !== 200) {
      await deletePayload(p.raw);
      test.skip();
      return;
    }
    const snap = await snapResp.json();
    if (snap?.payloadDescriptor?.state !== 'PAYLOAD_STATE_ACTIVE') {
      await deletePayload(p.raw);
      test.skip();
      return;
    }

    // A GET does not move it: 409, and it is still on the GPU.
    const refused = await page.request.get(`/v1/payloads/${p.urlSafe}/download`);
    expect(refused.status()).toBe(409);
    const after = await (await page.request.get(`/v1/payloads/${p.urlSafe}/snapshot`)).json();
    expect(after?.payloadDescriptor?.tier).toBe('TIER_GPU');

    // After an explicit spill it downloads.
    const spill = await page.request.post('/v1/payloads/spill', {
      data: { ids: [{ value: p.raw }], policy: 'SPILL_POLICY_BLOCKING', fsync: true },
    });
    expect(spill.status()).toBe(200);
    const response = await page.request.get(`/v1/payloads/${p.urlSafe}/download`);
    expect(response.status()).toBe(200);
    const contentDisposition = response.headers()['content-disposition'] ?? '';
    expect(contentDisposition).toContain('attachment');
    expect(contentDisposition).toMatch(/payload-.+\.bin/);

    await deletePayload(p.raw);
  });

  test('download refuses an id that is not a payload id', async ({ page }) => {
    // The id used to go unchecked into the gateway's own sub-requests: an
    // encoded space crashed the handler, and "spill%3F" called another route.
    for (const id of ['x%20y', 'spill%3F', 'not-a-uuid']) {
      const response = await page.request.get(`/v1/payloads/${id}/download`);
      expect(response.status(), id).toBe(400);
    }
    // The gateway is still there.
    expect((await page.request.get('/healthz')).status()).toBe(200);
  });
});
