import { test, expect } from '@playwright/test';

test.describe('Admin page', () => {
  test.beforeEach(async ({ page }) => {
    await page.goto('/');
    await page.locator('.nav-item', { hasText: 'Admin' }).click();
    await expect(page.locator('h2')).toHaveText('Admin');
  });

  test('shows all five tier stat cards', async ({ page }) => {
    // Five since the cold disk tier landed: 'Disk' is no longer a label at
    // all, and matching it would resolve to both Hot and Cold.
    for (const tier of ['GPU', 'RAM', 'Hot', 'Cold', 'Object']) {
      await expect(page.locator('.tier-card', { hasText: tier })).toBeVisible();
    }
  });

  test('each card shows a payload count and bytes value', async ({ page }) => {
    // Wait for stats to load (cards only render once API returns)
    const cards = page.locator('.tier-card');
    await expect(cards).toHaveCount(5, { timeout: 8000 });

    for (let i = 0; i < 5; i++) {
      const card = cards.nth(i);
      // stat-value elements: first is payload count, second is bytes
      const statValues = card.locator('.stat-value');
      await expect(statValues.nth(0)).toBeVisible();  // count
      await expect(statValues.nth(1)).toBeVisible();  // bytes
    }
  });

  test('shows totals card with total payloads and bytes', async ({ page }) => {
    const totals = page.locator('.totals');
    await expect(totals).toBeVisible();
    await expect(totals.locator('.totals-row', { hasText: 'Total payloads' })).toBeVisible();
    await expect(totals.locator('.totals-row', { hasText: 'Total bytes' })).toBeVisible();
  });

  test('refresh button reloads stats without error', async ({ page }) => {
    await page.locator('button', { hasText: '↺ Refresh' }).click();
    await expect(page.locator('.error-msg')).toHaveCount(0);
    await expect(page.locator('.tier-card').first()).toBeVisible();
  });

  test('stat values are numeric strings or formatted bytes', async ({ page }) => {
    const firstCard = page.locator('.tier-card').first();
    const countText = await firstCard.locator('.stat-value').first().textContent();
    expect(countText).toMatch(/^\d+$/);
  });

  test('lists the rings the server reports', async ({ page }) => {
    await page.route('**/v1/admin/stats', (route) => route.fulfill({ json: {
      payloadsRam: '2', bytesRam: '2048',
      rings: [{ ringId: 'iq', slotsTotal: 8, slotsAvailable: 5, slotsWriting: 1, slotsLeased: 2,
        leasesActive: '3', slotsReclaimed: '4', slotCapacityBytes: '1048576' }],
    } }));
    await page.locator('button', { hasText: 'Refresh' }).click();
    const cells = page.getByTestId('rings-table').locator('tbody tr').first().locator('td');
    await expect(cells.nth(0)).toHaveText('iq');
    await expect(cells.nth(1)).toHaveText('5 of 8');
    await expect(cells.nth(4)).toHaveText('3');
    await expect(cells.nth(6)).toHaveText('1.0 MB');
  });

  test('shows no ring table when there are no rings', async ({ page }) => {
    await page.route('**/v1/admin/stats', (route) => route.fulfill({ json: { rings: [] } }));
    await page.locator('button', { hasText: 'Refresh' }).click();
    await expect(page.locator('.tier-card')).toHaveCount(5);
    await expect(page.getByTestId('rings-table')).toHaveCount(0);
  });
});
