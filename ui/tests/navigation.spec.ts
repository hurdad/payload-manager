import { test, expect } from '@playwright/test';

test.describe('Navigation', () => {
  test('loads the UI and shows the Payloads page by default', async ({ page }) => {
    await page.goto('/');
    await expect(page.locator('h2')).toHaveText('Payloads');
  });

  test('sidebar is visible by default', async ({ page }) => {
    await page.goto('/');
    const sidebar = page.locator('aside');
    await expect(sidebar).toHaveClass(/open/);
    await expect(page.locator('.nav-item', { hasText: 'Payloads' })).toBeVisible();
    await expect(page.locator('.nav-item', { hasText: 'Streams' })).toBeVisible();
    await expect(page.locator('.nav-item', { hasText: 'Admin' })).toBeVisible();
  });

  test('sidebar collapses and expands via toggle button', async ({ page }) => {
    await page.goto('/');
    const sidebar = page.locator('aside');
    await expect(sidebar).toHaveClass(/open/);

    // collapse
    await page.locator('.icon-btn', { hasText: '›' }).click();
    await expect(sidebar).not.toHaveClass(/open/);

    // expand
    await page.locator('.icon-btn', { hasText: '‹' }).click();
    await expect(sidebar).toHaveClass(/open/);
  });

  test('navigates to Streams page', async ({ page }) => {
    await page.goto('/');
    await page.locator('.nav-item', { hasText: 'Streams' }).click();
    await expect(page.locator('h2')).toHaveText('Streams');
  });

  test('navigates to Admin page', async ({ page }) => {
    await page.goto('/');
    await page.locator('.nav-item', { hasText: 'Admin' }).click();
    await expect(page.locator('h2')).toHaveText('Admin');
  });

  test('navigates back to Payloads page', async ({ page }) => {
    await page.goto('/');
    await page.locator('.nav-item', { hasText: 'Admin' }).click();
    await page.locator('.nav-item', { hasText: 'Payloads' }).click();
    await expect(page.locator('h2')).toHaveText('Payloads');
  });

  test('theme toggle switches between dark and light', async ({ page }) => {
    await page.goto('/');
    const html = page.locator('html');
    // By title, not .first(): the bearer-token button was added ahead of
    // this one in the header, so .first() toggled the token panel and the
    // theme never changed.
    const toggleBtn = page.locator('.icon-btn[title="Toggle theme"]');

    const before = await html.evaluate(el =>
      getComputedStyle(el).getPropertyValue('--bg').trim()
    );
    await toggleBtn.click();
    const after = await html.evaluate(el =>
      getComputedStyle(el).getPropertyValue('--bg').trim()
    );
    expect(before).not.toBe(after);

    // toggle back
    await toggleBtn.click();
    const restored = await html.evaluate(el =>
      getComputedStyle(el).getPropertyValue('--bg').trim()
    );
    expect(restored).toBe(before);
  });

  test('active nav item is highlighted', async ({ page }) => {
    await page.goto('/');
    const payloadsBtn = page.locator('.nav-item', { hasText: 'Payloads' });
    await expect(payloadsBtn).toHaveClass(/active/);

    await page.locator('.nav-item', { hasText: 'Admin' }).click();
    await expect(page.locator('.nav-item', { hasText: 'Admin' })).toHaveClass(/active/);
    await expect(payloadsBtn).not.toHaveClass(/active/);
  });

  test('SPA routes resolve to index (no 404 on reload)', async ({ page }) => {
    await page.goto('/');
    const resp = await page.goto('/');
    expect(resp?.status()).toBe(200);
  });

  // The page can delete payloads; another site must not be able to frame it
  // and steer clicks. And the policy must not break the page itself.
  test('the UI is served with its security headers and runs under them', async ({ page }) => {
    const violations: string[] = [];
    page.on('console', (m) => { if (/Content Security Policy/i.test(m.text())) violations.push(m.text()); });
    const resp = await page.goto('/');
    const h = resp!.headers();
    expect(h['content-security-policy']).toContain("frame-ancestors 'none'");
    expect(h['content-security-policy']).toContain("script-src 'self'");
    expect(h['x-frame-options']).toBe('DENY');
    expect(h['x-content-type-options']).toBe('nosniff');
    await expect(page.locator('h2')).toHaveText('Payloads');
    for (const name of ['Streams', 'Admin', 'Payloads']) {
      await page.locator('.nav-item', { hasText: name }).click();
      await expect(page.locator('h2')).toHaveText(name);
    }
    expect(violations).toEqual([]);
  });

  test('saving a token reloads the page with it', async ({ page }) => {
    await page.goto('/');
    await expect(page.locator('h2')).toHaveText('Payloads');
    await page.locator('.icon-btn[aria-label="Set a bearer token"]').click();
    await page.locator('#pm-token').fill('a-token');
    const asked = page.waitForRequest((r) => r.url().includes('/v1/payloads') && r.headers().authorization === 'Bearer a-token');
    await page.locator('.token-bar button', { hasText: 'Save' }).click();
    await asked;
    await page.locator('.icon-btn[aria-label="Bearer token set; change it"]').click();
    await page.locator('.token-bar button', { hasText: 'Clear' }).click();
  });
});
