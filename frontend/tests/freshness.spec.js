// Screens open at once from what is already known. These tests check that this never shows old data.
import { readFileSync } from 'node:fs';
import { test, expect } from '@playwright/test';

const app = readFileSync('../static/react/index.html', 'utf8');
const NOW = 1000000;

// A small server that remembers changes, counts requests and can answer slowly.
async function serve(page) {
  const server = { asked: [], slow: 0, broken: false, loads: 0, hold: null,
    words: [1, 2, 3].map(id => ({ id, de: 'Wort' + id, en: 'word' + id, stage: 0, due: 0, line_de: 'Satz ' + id, line_en: 'Line ' + id, })),
    decks: [{ name: 'A1_Food', count: 3, folder: '' }], cards: { A1_Food: [1, 2, 3].map(id => ({ de: 'Wort' + id, en: 'word' + id })) },
    books: [{ id: 1, name: 'Hase', pages: 9, page: 1 }], habits: [{ id: 'h', name: 'Lesen', icon: 'book', done: [] }] };
  server.count = path => server.asked.filter(item => item === path).length;
  await page.route('**/*', async route => {
    const request = route.request(), url = new URL(request.url()), path = url.pathname, method = request.method();
    if (path.startsWith('/static/')) return route.fulfill({ path: '..' + path });
    if (request.isNavigationRequest()) { server.loads++; return route.fulfill({ contentType: 'text/html', body: ['/pdf', '/video', '/story'].includes(path) ? '<a href="/library">Library</a>' : app }); }
    server.asked.push(method + ' ' + path);
    const body = request.postData()?.startsWith('{') ? request.postDataJSON() : null;
    let answer = {};
    if (path === '/review' && method === 'POST') {
      const word = server.words.find(w => w.id === body.id);
      Object.assign(word, { stage: body.missed ? 0 : 1, due: NOW + (body.missed ? 600 : 86400) });
      answer = { stage: word.stage, due: word.due, now: NOW };
    } else if (path === '/review') answer = { words: server.words, skipped: 0, now: NOW, learned: 5, days: [1] };
    else if (path === '/review/colors') answer = { colors: [] };
    else if (path === '/decks') answer = server.decks;
    else if (path === '/cards') answer = server.cards[url.searchParams.get('deck')] || [];
    else if (path === '/lines/generate') answer = { items: [] };
    else if (path === '/api/books') answer = server.books;
    else if (path === '/habits') answer = { habits: server.habits };
    else if (path === '/deck/update') {
      server.cards[body.name] = body.content.split('\n').filter(Boolean).map(line => { const [en, de] = line.slice(1, -1).split('","'); return { en, de }; });
      server.decks = server.decks.map(d => d.name === body.name ? { ...d, count: server.cards[body.name].length } : d);
      server.words = server.words.filter(w => server.cards[body.name].some(c => c.de === w.de));
      answer = { ok: true };
    } else if (path === '/deck/create') { server.decks = [{ name: body.name, count: 1, folder: '' }, ...server.decks]; answer = { ok: true }; }
    else if (path === '/deck/rename') { server.decks = server.decks.map(d => d.name === body.old_name ? { ...d, name: body.new_name } : d); answer = { ok: true }; }
    else if (path === '/deck/delete') { server.decks = server.decks.filter(d => d.name !== body.name); answer = { ok: true }; }
    else if (path === '/habits/h/check') { server.habits = [{ ...server.habits[0], done: body.done ? [body.date] : [] }]; answer = server.habits[0]; }
    else if (path === '/tts') return route.fulfill({ status: 404, json: {} });
    // The answer is made now but may arrive much later.
    const text = JSON.stringify(answer);
    if (method === 'GET' && server.hold && path === server.hold.path) await server.hold.until;
    if (server.slow && method === 'GET') await new Promise(resolve => setTimeout(resolve, server.slow));
    if (server.broken) return route.fulfill({ status: 503, json: { detail: 'Database is offline' } }).catch(() => {});
    return route.fulfill({ contentType: 'application/json', body: text }).catch(() => {});
  });
  return server;
}
const tab = (page, name) => page.getByRole('navigation', { name: 'Main navigation' }).getByRole('link', { name, exact: true }).click();
const level = (page, name) => page.getByRole('region', { name, exact: true }).locator('.level-title b');
const settled = (page, server) => expect.poll(() => ['/review', '/decks', '/api/books', '/habits'].every(path => server.count('GET ' + path) > 0)).toBe(true).then(() => page.waitForTimeout(500));
const shownAgain = page => page.evaluate(() => document.dispatchEvent(new Event('visibilitychange')));

async function answer(page, key) {
  await page.keyboard.press('Space');
  await expect(page.locator('.prompt p')).toBeVisible();
  await page.keyboard.press(key);
}

test('tabs open without a new page, a request or a loading message', async ({ page }) => {
  const server = await serve(page);
  await page.goto('/');
  await settled(page, server);
  for (const path of ['/review', '/decks', '/api/books', '/habits']) expect(server.count('GET ' + path)).toBe(1);
  server.asked.length = 0;
  server.slow = 3000;
  await tab(page, 'Library');
  await expect(level(page, 'New')).toHaveText('3', { timeout: 500 });
  await page.getByRole('button', { name: 'Decks', exact: true }).click();
  await expect(page.locator('.deck-levels')).toBeVisible({ timeout: 500 });
  await tab(page, 'Learn');
  await expect(page.locator('.welcome li').last()).toHaveText('3new words', { timeout: 500 });
  await page.getByRole('link', { name: 'Books' }).click();
  await expect(page.locator('.shelf li')).toHaveCount(1, { timeout: 500 });
  await page.goBack();
  await page.getByRole('link', { name: 'Streaks' }).click();
  await expect(page.locator('.podium')).toContainText('Lesen', { timeout: 500 });
  // The navigation bar may fetch the empty page of a tab in advance; that is no data.
  const pages = ['GET /', 'GET /library'];
  expect(server.asked.filter(item => !pages.includes(item) && !item.includes('/tts') && !item.includes('/colors'))).toEqual([]);
  expect(server.loads).toBe(1);
});

test('an answer shows at once in every screen, also when an older request ends later', async ({ page }) => {
  const server = await serve(page);
  await page.goto('/');
  await settled(page, server);
  let release;
  server.hold = { path: '/review', until: new Promise(resolve => { release = resolve; }) };
  await shownAgain(page);
  await expect.poll(() => server.count('GET /review')).toBe(2);
  server.hold = null;
  await page.getByRole('button', { name: 'Start', exact: true }).click();
  await answer(page, 'ArrowRight');
  await expect(page.locator('.prompt h2')).toHaveText('Wort2');
  release();
  await tab(page, 'Library');
  await expect(level(page, 'New')).toHaveText('2');
  await expect(level(page, 'Level 1')).toHaveText('1');
  await page.waitForTimeout(400);
  await expect(level(page, 'New')).toHaveText('2');
  await tab(page, 'Learn');
  await expect(page.locator('.prompt h2')).toHaveText('Wort2');
  // The next start of the app must not begin with the old number either.
  server.slow = 1500;
  await page.goto('/library');
  await expect(level(page, 'New')).toHaveText('2', { timeout: 1000 });
});

test('words become due while the app is open, without asking the server', async ({ page }) => {
  await page.clock.install();
  const server = await serve(page);
  server.words[0] = { ...server.words[0], stage: 1, due: NOW + 3600 };
  await page.goto('/');
  await expect(page.locator('.welcome li').first()).toHaveText('0to review');
  await page.clock.runFor(3000);
  await tab(page, 'Library');
  await page.clock.fastForward(3700 * 1000);
  server.slow = 100000;
  await tab(page, 'Learn');
  await expect(page.locator('.welcome li').first()).toHaveText('1to review');
});

test('a tick from yesterday does not count after midnight', async ({ page }) => {
  await page.clock.install({ time: new Date(2026, 11, 23, 23, 58) });
  const server = await serve(page);
  await page.goto('/streaks');
  await page.getByRole('button', { name: 'Mark Lesen done today' }).click();
  await expect(page.getByText('All done today')).toBeVisible();
  await tab(page, 'Learn');
  await page.clock.fastForward(5 * 60000);
  server.slow = 100000;
  await page.getByRole('link', { name: 'Streaks' }).click();
  await expect(page.getByText('0 of 1 done today')).toBeVisible();
  await expect(page.locator('.podium-pill')).toContainText('1 day');
});

test('deck changes reach the word list, the decks and practice', async ({ page }) => {
  const server = await serve(page);
  await page.goto('/library#decks/A1');
  await settled(page, server);
  await expect(page.locator('.deck-list')).toContainText('3 cards');
  await page.getByRole('link', { name: 'Edit A1 Food' }).click();
  await page.getByRole('button', { name: 'Delete Wort2' }).click();
  await expect(page.getByRole('status')).toContainText('Deleted Wort2');
  await page.getByRole('link', { name: 'Back to decks' }).click();
  await expect(page.locator('.deck-list')).toContainText('2 cards');
  await page.getByRole('button', { name: 'My words' }).click();
  await expect(level(page, 'New')).toHaveText('2');
  await page.goto('/library#decks/A1');
  await page.getByRole('link', { name: 'Edit A1 Food' }).click();
  await page.getByRole('button', { name: 'Rename' }).click();
  await page.getByRole('dialog').getByLabel('Deck name').fill('A1 Drinks');
  await page.getByRole('dialog').getByRole('button', { name: 'Rename' }).click();
  await expect(page.getByRole('heading', { name: 'A1 Drinks' })).toBeVisible();
  await page.getByRole('link', { name: 'Back to decks' }).click();
  await expect(page.locator('.deck-open span').first()).toContainText('A1 Drinks');
  await page.getByRole('link', { name: 'Edit A1 Drinks' }).click();
  await page.getByRole('button', { name: 'Delete deck' }).click();
  await page.getByRole('dialog').getByRole('button', { name: 'Delete deck' }).click();
  await expect(page.getByText('No decks yet.').first()).toBeVisible();
});

test('a new deck is listed right away and unsaved text is protected', async ({ page }) => {
  const server = await serve(page);
  await page.goto('/library#decks');
  await settled(page, server);
  await page.getByRole('link', { name: 'Add deck' }).click();
  await page.getByLabel('Deck name').fill('A2 Reise');
  await page.getByRole('textbox', { name: 'Cards' }).fill('the train, der Zug');
  let asked = 0;
  page.on('dialog', dialog => { asked++; return dialog.dismiss(); });
  await tab(page, 'Learn');
  await page.goBack();
  await expect.poll(() => asked).toBe(2);
  await expect(page.getByRole('textbox', { name: 'Cards' })).toHaveValue('the train, der Zug');
  await page.getByRole('button', { name: 'Create deck' }).click();
  await expect(page.getByRole('link', { name: /A2 Elementary/ })).toContainText('1 deck');
  expect(asked).toBe(2);
});

test('changes from another device appear and errors are never kept', async ({ page }) => {
  const server = await serve(page);
  await page.goto('/library');
  await settled(page, server);
  server.words = [...server.words, { id: 9, de: 'Neu', en: 'new', stage: 0, due: 0 }];
  await shownAgain(page);
  await expect(level(page, 'New')).toHaveText('4');
  server.broken = true;
  await shownAgain(page);
  await expect(page.getByRole('alert')).toContainText('Database is offline');
  await expect(level(page, 'New')).toHaveText('4');
  server.broken = false;
  await page.getByRole('button', { name: 'Reload' }).click();
  await expect(page.getByRole('alert')).toHaveCount(0);
  await expect(level(page, 'New')).toHaveText('4');
});

test('an old or damaged saved list cannot break a screen', async ({ page }) => {
  const server = await serve(page);
  await page.addInitScript(() => {
    localStorage.setItem('data-v1:/decks', JSON.stringify({ at: Date.now(), data: [{ name: 'A1_Food' }] }));
    localStorage.setItem('data-v1:/review', '{"data": {"wor');
  });
  server.slow = 600;
  await page.goto('/library#decks');
  await expect(page.getByRole('link', { name: /A1 Beginner/ })).toContainText('1 deck');
  await page.getByRole('button', { name: 'My words' }).click();
  await expect(level(page, 'New')).toHaveText('3');
  expect(server.count('GET /decks')).toBe(1);
});
