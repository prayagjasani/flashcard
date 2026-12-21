import { readFileSync } from 'node:fs';
import { test, expect } from '@playwright/test';

const sentences = [
  { de: 'Der kleine Hase sprang über den Zaun.', en: 'The little hare jumped over the fence.', paragraph: 0 },
  { de: 'Er sah seine Mutter.', en: 'He saw his mother.', paragraph: 0 },
  { de: '„Guten Abend!“, sagte sie.', en: '"Good evening!" she said.', paragraph: 1 },
];

async function open(page, { place = '', ready = true } = {}) {
  const log = [];
  const state = { waits: ready ? 0 : 2, prepared: ready ? [1] : [], failed: false };
  const words = [
    { id: 1, de: 'der Hase', en: 'the hare', form: 'Hase', sentence: 0, done: false },
    { id: 2, de: 'springen', en: 'to jump', form: 'sprang', sentence: 0, done: false },
    { id: 3, de: 'die Mutter', en: 'mother', form: 'Mutter', sentence: 1, done: true },
  ];
  await page.route('**/books', route => route.fulfill({ contentType: 'text/html', body: readFileSync('../static/react/index.html', 'utf8') }));
  await page.route('**/tts?*', route => route.fulfill({ contentType: 'audio/mpeg', body: 'x' }));
  await page.route('**/api/**', async route => {
    const url = new URL(route.request().url()), method = route.request().method();
    if (!url.pathname.endsWith('/image')) log.push(method + ' ' + url.pathname);
    const json = body => route.fulfill({ json: body });
    if (url.pathname === '/api/books') return method === 'POST' ? json({ id: 1, name: 'Neu', pages: 3, page: 1 }) :
      json([{ id: 1, name: 'Der kleine Hase', pages: 3, page: 1 }]);
    if (method === 'DELETE') return json({ ok: true });
    const word = url.pathname.match(/book-words\/(\d+)/);
    if (word) {
      const { missed } = route.request().postDataJSON();
      if (!missed) words.find(w => w.id === Number(word[1])).done = true;
      return json({ done: !missed });
    }
    const number = Number(url.pathname.match(/pages\/(\d+)/)?.[1]);
    if (url.pathname.endsWith('/prepare')) { state.failed = false; state.prepared.push(number); return json({ status: 'working' }); }
    if (url.pathname.endsWith('/position')) return json({ ok: true });
    if (url.pathname.endsWith('/image')) return route.fulfill({ contentType: 'image/svg+xml', body: '<svg xmlns="http://www.w3.org/2000/svg" width="60" height="80"/>' });
    const info = { book: { id: 1, name: 'Der kleine Hase', pages: 3 }, number };
    if (state.failed) return json({ ...info, status: 'failed', error: 'The words could not be prepared' });
    if (!state.prepared.includes(number)) return json({ ...info, status: 'missing' });
    if (state.waits-- > 0) return json({ ...info, status: 'working' });
    return json({ ...info, status: 'ready', sentences, words, opened: words.every(w => w.done) });
  });
  await page.goto('/books' + place);
  return { log, state };
}

async function answer(page, key) {
  await page.keyboard.press('Space');
  await expect(page.locator('.prompt p')).toBeVisible();
  await page.keyboard.press(key);
}

for (const width of [320, 390, 1280]) test('learn a page and then read it at ' + width, async ({ page }, info) => {
  await page.setViewportSize({ width, height: 850 });
  const { log } = await open(page);
  await page.screenshot({ path: info.outputPath('shelf.png') });
  await page.getByRole('button', { name: /^Der kleine Hase/ }).click();
  const word = page.locator('.prompt h2');
  await expect(word).toHaveText('der Hase');
  await expect(page.locator('.prompt')).toContainText('Der kleine Hase sprang über den Zaun.');
  await expect(page.locator('.page-text')).toHaveCount(0);
  await expect(page.getByText('1 of 3 words')).toBeVisible();
  await page.waitForTimeout(300);
  await page.screenshot({ path: info.outputPath('words.png') });
  // Missed words return after the others.
  await answer(page, 'ArrowLeft');
  await expect(word).toHaveText('springen');
  await expect(page.getByText('1 of 3 words')).toBeVisible();
  await page.reload();
  await expect(word).toHaveText('der Hase');
  await answer(page, 'ArrowLeft');
  await expect(word).toHaveText('springen');
  await answer(page, 'ArrowRight');
  await expect(page.getByText('2 of 3 words')).toBeVisible();
  await expect(word).toHaveText('der Hase');
  await expect(page.locator('.prompt p')).toHaveCount(0);
  await answer(page, 'ArrowRight');
  await expect(page.locator('.page-text')).toBeVisible();
  await expect(page.locator('.page-text p')).toHaveCount(2);
  await page.getByRole('button', { name: 'sprang', exact: true }).click();
  await expect(page.locator('.meaning')).toContainText('springen · to jump');
  await expect(page.locator('.meaning')).toContainText('The little hare jumped over the fence.');
  await page.waitForTimeout(300);
  await page.screenshot({ path: info.outputPath('read.png') });
  expect(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth)).toBe(true);
  await page.getByRole('button', { name: 'Original page' }).click();
  await expect(page.getByRole('img', { name: 'Page 1' })).toBeVisible();
  expect(log).toContain('POST /api/books/1/pages/2/prepare');
  expect(log).not.toContain('POST /api/books/1/pages/3/prepare');
  await page.getByRole('button', { name: 'Next page' }).last().click();
  expect(new URL(page.url()).hash).toBe('#1/2');
  // The daily review is not affected by the book.
  expect(await page.evaluate(() => sessionStorage.getItem('review_session'))).toBeNull();
});

test('a page is prepared in the background and can be retried', async ({ page }) => {
  const { state } = await open(page, { place: '#1/1', ready: false });
  await expect(page.getByText('Preparing page 1…')).toBeVisible();
  await expect(page.locator('.prompt h2')).toHaveText('der Hase', { timeout: 10000 });
  state.failed = true;
  await page.getByRole('button', { name: 'Next page' }).click();
  await expect(page.getByRole('alert')).toContainText('The words could not be prepared');
  await page.getByRole('button', { name: 'Try again' }).click();
  await expect(page.locator('.prompt h2')).toHaveText('der Hase', { timeout: 10000 });
  await page.getByRole('textbox', { name: 'Page number' }).fill('3');
  await page.keyboard.press('Enter');
  await expect.poll(() => new URL(page.url()).hash).toBe('#1/3');
});

test('add and delete a book', async ({ page }) => {
  const { log } = await open(page);
  await page.getByRole('button', { name: 'Delete Der kleine Hase' }).click();
  await page.getByRole('button', { name: 'Delete book' }).click();
  await expect(page.getByText('Add a German PDF.')).toBeVisible();
  expect(log).toContain('DELETE /api/books/1');
  await page.getByLabel('Choose a PDF book').setInputFiles({ name: 'Mein_Buch.pdf', mimeType: 'application/pdf', buffer: Buffer.from('%PDF') });
  await expect.poll(() => new URL(page.url()).hash).toBe('#1/1');
  await page.getByRole('button', { name: 'All books' }).click();
  await expect(page.getByRole('button', { name: 'Add book' })).toBeVisible();
});
