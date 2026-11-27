/**
 * Payload labels, against the real gateway and service: the list filter,
 * the chips in the Labels column, and the editor in the detail panel.
 *
 * Every payload here carries a run label unique to this file's run, so the
 * filter isolates them from whatever else the suite has allocated.
 */

import { test, expect } from '@playwright/test';
import { createPayload, deletePayload, listPayloads, updateLabels, PayloadIds } from './helpers/api.js';
import { randomUUID } from 'node:crypto';

const RUN = `e2e-${randomUUID().slice(0, 8)}`;
let a: PayloadIds; // run=RUN, stage=raw
let b: PayloadIds; // run=RUN, stage=decoded

/** The row whose UUID cell matches the payload. */
function row(page, id: PayloadIds) {
  const hex = Buffer.from(id.raw, 'base64').toString('hex');
  const uuid = `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`;
  return page.locator('tr.payload-row', { has: page.locator('td.uuid-cell', { hasText: uuid }) });
}

test.describe('Payload labels', () => {
  test.beforeAll(async () => {
    a = await createPayload(64, 'TIER_RAM', { run: RUN, stage: 'raw' });
    b = await createPayload(64, 'TIER_RAM', { run: RUN, stage: 'decoded' });
  });

  test.afterAll(async () => {
    if (a) await deletePayload(a.raw);
    if (b) await deletePayload(b.raw);
  });

  test('the API filters by label selector', async () => {
    const both = await listPayloads(undefined, undefined, undefined, { run: RUN });
    expect(both.totalCount).toBe(2);
    const one = await listPayloads(undefined, undefined, undefined, { run: RUN, stage: 'raw' });
    expect(one.payloads.map((p) => p.id.value)).toEqual([a.raw]);
    expect(one.payloads[0].labels).toEqual({ run: RUN, stage: 'raw' });
  });

  test('the list sends the filter as labelSelector[key]=value', async ({ page }) => {
    await page.goto('/');
    const req = page.waitForRequest((r) => new URL(r.url()).searchParams.has(`labelSelector[run]`));
    await page.getByLabel('Filter by label').fill(`run=${RUN}`);
    await page.getByRole('button', { name: 'Add', exact: true }).click();
    const url = new URL((await req).url());
    expect(url.searchParams.get('labelSelector[run]')).toBe(RUN);
  });

  test('filtering by label shows only matching payloads, with their chips', async ({ page }) => {
    await page.goto('/');
    await page.getByLabel('Filter by label').fill(`run=${RUN}`);
    await page.getByRole('button', { name: 'Add', exact: true }).click();

    await expect(page.locator('[data-testid="label-filter-chip"]')).toHaveText([new RegExp(`run=${RUN}`)]);
    await expect(page.locator('tr.payload-row')).toHaveCount(2);
    await expect(page.locator('.count-line')).toContainText('of 2 payloads');
    await expect(row(page, a).locator('.labels-cell')).toContainText('stage=raw');

    // Clicking a chip in the table narrows the filter to it.
    await row(page, b).locator('.labels-cell button', { hasText: 'stage=decoded' }).click();
    await expect(page.locator('tr.payload-row')).toHaveCount(1);
    await expect(row(page, b)).toBeVisible();

    // Removing a filter chip widens it again, and the filter survives a reload.
    await page.reload();
    await expect(page.locator('[data-testid="label-filter-chip"]')).toHaveCount(2);
    await page.getByRole('button', { name: 'Remove filter stage=decoded' }).click();
    await expect(page.locator('tr.payload-row')).toHaveCount(2);
  });

  test('a filter nobody matches shows no payloads', async ({ page }) => {
    await page.goto('/');
    await page.getByLabel('Filter by label').fill(`run=${RUN}-none`);
    await page.getByRole('button', { name: 'Add', exact: true }).click();
    await expect(page.getByText('No payloads found.')).toBeVisible();
  });

  test('text without key=value is refused in the browser', async ({ page }) => {
    await page.goto('/');
    await page.getByLabel('Filter by label').fill('justakey');
    await page.getByRole('button', { name: 'Add', exact: true }).click();
    await expect(page.locator('.label-filter-bar .error-msg')).toHaveText('Use key=value');
  });

  test('the labels tab sets and removes labels', async ({ page }) => {
    await page.goto('/');
    await page.getByLabel('Filter by label').fill(`run=${RUN}`);
    await page.getByRole('button', { name: 'Add', exact: true }).click();
    await row(page, a).locator('td.uuid-cell').click();
    await page.locator('.detail-tab', { hasText: 'labels' }).click();

    await page.getByLabel('New label').fill('owner=e2e');
    await page.getByRole('button', { name: 'Set label' }).click();
    await expect(row(page, a).locator('.labels-cell')).toContainText('owner=e2e');

    await page.getByRole('button', { name: 'Remove label stage' }).click();
    await expect(row(page, a).locator('.labels-cell')).not.toContainText('stage=');

    const now = await listPayloads(undefined, undefined, undefined, { run: RUN, owner: 'e2e' });
    expect(now.payloads.map((p) => p.id.value)).toEqual([a.raw]);
    expect(now.payloads[0].labels).toEqual({ run: RUN, owner: 'e2e' });

    // Put it back for any test that runs after this one.
    await updateLabels(a.raw, { stage: 'raw' }, ['owner']);
  });

  test('an invalid key is reported from the server', async ({ page }) => {
    await page.goto('/');
    await page.getByLabel('Filter by label').fill(`run=${RUN}`);
    await page.getByRole('button', { name: 'Add', exact: true }).click();
    await row(page, b).locator('td.uuid-cell').click();
    await page.locator('.detail-tab', { hasText: 'labels' }).click();
    await page.getByLabel('New label').fill('Bad Key=x');
    await page.getByRole('button', { name: 'Set label' }).click();
    await expect(page.locator('.labels-editor .error-msg')).toContainText('Error');
  });
});
