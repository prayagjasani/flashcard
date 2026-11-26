import { test, expect } from '@playwright/test';

async function openFocus(page) {
  await page.emulateMedia({ reducedMotion: 'reduce' });
  // The test server serves files; mirror FastAPI's /focus app-shell route.
  await page.route('**/focus', async route => {
    const response = await route.fetch({ url: new URL('/static/react/index.html', route.request().url()).href });
    await route.fulfill({ response });
  });
  await page.route('**/home-data', route => route.fulfill({ json: { folders: [], decks: [] } }));
  await page.goto('/static/react/index.html');
  await expect(page.getByText('Loading your library…', { exact: true })).toHaveCount(0);
  await expect(page.getByRole('heading', { name: 'Room for something new' })).toBeVisible();
  await page.getByRole('link', { name: 'Focus', exact: true }).click();
  await expect(page.getByRole('heading', { name: 'Find your focus' })).toBeVisible();
  await page.clock.install();
}

test('one minute changes color, waits in red and restarts from any part of the screen', async ({ page }) => {
  await openFocus(page);
  await page.getByRole('button', { name: 'Start 1 minute focus timer', exact: true }).click();
  const screen = page.locator('.focus-session');
  await expect(screen).toHaveAttribute('data-phase', 'green');
  await expect(page.getByRole('timer')).toHaveText('1:00');
  await screen.click({ position: { x: 10, y: 100 } });
  await page.clock.runFor(30000);
  await expect(screen).toHaveAttribute('data-phase', 'yellow');
  await expect(page.getByRole('timer')).toHaveText('0:30');
  await page.clock.runFor(20000);
  await expect(screen).toHaveAttribute('data-phase', 'red');
  await expect(page.getByRole('button', { name: /restart/i })).toHaveCount(0);
  await screen.click({ position: { x: 10, y: 100 } });
  await expect(screen).toHaveAttribute('data-phase', 'green');
  await expect(page.getByRole('timer')).toHaveText('1:00');
  await page.clock.fastForward(90000);
  await expect(screen).toHaveAttribute('data-phase', 'red');
  await expect(page.getByRole('timer')).toHaveText('0:00');
  await page.clock.runFor(30000);
  await expect(screen).toHaveAttribute('data-phase', 'red');
  await page.getByRole('heading', { name: 'Come back to now.' }).click();
  await expect(page.getByRole('timer')).toHaveText('1:00');
  await page.getByRole('button', { name: 'End session' }).click();
  await expect(page.getByRole('heading', { name: 'Find your focus' })).toBeVisible();
});

for (const minutes of [2, 3, 4, 5]) {
  test(`${minutes} minute interval uses halfway yellow and final ten seconds red`, async ({ page }) => {
    await openFocus(page);
    await page.getByRole('button', { name: `Start ${minutes} minute focus timer`, exact: true }).click();
    const screen = page.locator('.focus-session');
    await expect(page.getByRole('timer')).toHaveText(`${minutes}:00`);
    await page.clock.fastForward(minutes * 30000);
    await expect(screen).toHaveAttribute('data-phase', 'yellow');
    await page.clock.fastForward(minutes * 30000 - 10000);
    await expect(screen).toHaveAttribute('data-phase', 'red');
    await screen.focus();
    await page.keyboard.press('Space');
    await expect(screen).toHaveAttribute('data-phase', 'green');
    await expect(page.getByRole('timer')).toHaveText(`${minutes}:00`);
  });
}

test('focus setup and timer fit a small mobile screen', async ({ page }, testInfo) => {
  await page.setViewportSize({ width: 320, height: 640 });
  await openFocus(page);
  expect(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth)).toBe(true);
  await page.screenshot({ path: testInfo.outputPath('focus-setup.png'), fullPage: true });
  await page.getByRole('button', { name: 'Start 1 minute focus timer', exact: true }).click();
  await page.clock.fastForward(50000);
  await expect(page.locator('.focus-session')).toHaveCSS('background-color', 'rgb(237, 107, 100)');
  await page.screenshot({ path: testInfo.outputPath('focus-red.png'), animations: 'disabled' });
  expect(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth)).toBe(true);
});
