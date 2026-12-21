import { test, expect } from '@playwright/test';

for (const width of [390, 1280]) {
  test('review and word lists at ' + width, async ({ page }, info) => {
    await page.setViewportSize({ width, height: 850 });
    const data = { now: 10000, learned: 5, days: [1,3,7,14,30,60], words: [
      { id: 1, de: 'Danke', en: 'Thanks', due: 0, stage: 0 },
      { id: 2, de: 'die Sonne', en: 'the sun', due: 9900, stage: 4 }
    ] };
    await page.route('**/review', route => {
      if (route.request().method() === 'GET') return route.fulfill({ json: data });
      expect(route.request().postDataJSON()).toEqual({ id: 2, due: 9900, elapsed_ms: expect.any(Number), missed: false });
      return route.fulfill({ json: { now: 10001, due: 2602001, stage: 5 } });
    });
    await page.goto('/static/react/index.html');
    await expect(page.locator('.prompt h2')).toHaveText('die Sonne');
    await expect(page.getByText('the sun')).toHaveCount(0);
    await page.screenshot({path: info.outputPath('home.png')});
    await page.getByRole('button', {name:'Flip card'}).click();
    await expect(page.locator('.prompt p')).toHaveText('the sun');
    const surface = page.locator('.card-surface');
    await surface.click({position:{x:50,y:50}});
    await expect(page.locator('.prompt p')).toHaveText('the sun');
    const box = await surface.boundingBox();
    await page.mouse.move(box.x + 40, box.y + 55);
    await page.mouse.down();
    await page.mouse.move(box.x + 170, box.y + 55, {steps: 6});
    await page.mouse.up();
    await expect(page.locator('.prompt h2')).toHaveText('Danke');
    await page.getByRole('button', {name: /Learned/}).click();
    await expect(page.locator('.words li')).toContainText('die Sonne');
    await page.getByRole('searchbox').fill('other');
    await expect(page.getByText('No matching words.')).toBeVisible();
    expect(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth)).toBe(true);
  });
}

for (const missed of [true,false]) test('timed flip with missed = ' + missed, async ({page}) => {
  const posts = [];
  await page.route('**/review', route => {
    if (route.request().method() === 'GET') return route.fulfill({ json: {
      words: [{id: 3, de: 'Apfel', en: 'apple', due: 0, stage: 0}], learned: 5, now: 10000
    }});
    posts.push(route.request().postDataJSON());
    return route.fulfill({json: {now: 10005, due: 10605, stage: 0}});
  });
  await page.clock.install();
  await page.goto('/static/react/index.html');
  await expect(page.locator('.prompt h2')).toHaveText('Apfel');
  await page.clock.fastForward(4200);
  await page.keyboard.press('Space');
  await expect(page.locator('.prompt p')).toHaveText('apple');
  await page.clock.fastForward(15000);
  const rect = await page.locator('.card-surface').boundingBox();
  await page.mouse.move(rect.x + 250, rect.y + 60);
  await page.mouse.down();
  await page.mouse.move(rect.x + (missed ? 100 : 400), rect.y + 60, {steps: 6});
  await page.mouse.up();
  await expect(page.getByText(/All caught up/)).toBeVisible();
  expect(posts).toHaveLength(1);
  expect(posts[0].missed).toBe(missed);
  if (missed) {
    expect(posts[0]).not.toHaveProperty('elapsed_ms');
    return;
  }
  expect(posts[0].elapsed_ms).toBeGreaterThanOrEqual(4200);
  expect(posts[0].elapsed_ms).toBeLessThan(10000);
});
