import { readFileSync } from 'node:fs';
import { test, expect } from '@playwright/test';

const app = readFileSync('../static/react/index.html', 'utf8');
const words = [{ de: 'das Brot', en: 'the bread' }, { de: 'der Käse', en: 'the cheese' }, { de: 'essen', en: 'to eat' }];
const lines = { items: words.map(card => ({ ...card, line_de: 'Satz mit ' + card.de, line_en: 'Line with ' + card.en })) };

// A small stand-in for the server that keeps the deck, so saving can be checked.
async function serve(page, { cards = words, answers = {} } = {}) {
  const server = { cards: [...cards], posts: [], answers };
  page.errors = [];
  page.on('pageerror', error => page.errors.push(error.message));
  await page.route('**/*', async route => {
    const request = route.request(), path = new URL(request.url()).pathname;
    if (path.startsWith('/static/')) return route.fulfill({ path: '..' + path });
    if (request.isNavigationRequest()) return route.fulfill({ contentType: 'text/html', body: app });
    if (request.method() !== 'GET') server.posts.push([path, request.postDataJSON()]);
    if (server.answers[path]) return route.fulfill(server.answers[path]);
    if (path === '/cards') return route.fulfill({ json: server.cards });
    if (path === '/decks') return route.fulfill({ json: [{ name: 'A1_Food', count: 3 }, { name: 'Verbs', count: 3 }] });
    if (path === '/home-data') return route.fulfill({ json: { folders: [], decks: [{ name: 'A1_Food', count: 3 }], folder_order: [] } });
    if (path === '/lines/generate') return route.fulfill({ json: lines });
    if (path === '/tts') return route.fulfill({ status: 404, json: {} });
    return route.fulfill({ json: { ok: true } });
  });
  return server;
}
test.afterEach(({ page }) => expect(page.errors || []).toEqual([]));

const german = page => page.locator('.card-rows strong');

test('editing changes the list only after the server saved it', async ({ page }) => {
  const server = await serve(page);
  await page.goto('/edit?deck=A1_Food');
  await expect(german(page)).toHaveText(words.map(card => card.de));
  await page.getByRole('button', { name: 'Delete der Käse' }).click();
  await expect(german(page)).toHaveText(['das Brot', 'essen']);
  expect(server.posts[0][1].previous).toContain('der Käse');
  expect(server.posts[0][1].content).not.toContain('der Käse');
  await page.getByRole('button', { name: 'Undo' }).click();
  await expect(german(page)).toHaveText(words.map(card => card.de));

  server.answers['/deck/update'] = { status: 409, json: { detail: 'This deck was changed somewhere else. Reload it and try again.' } };
  await page.getByRole('button', { name: 'Delete essen' }).click();
  await expect(page.getByRole('alert')).toContainText('changed somewhere else');
  await expect(german(page)).toHaveCount(3);
  await page.getByRole('button', { name: 'Add card' }).click();
  const dialog = page.getByRole('dialog');
  await dialog.getByLabel('German').fill('kochen');
  await dialog.getByLabel('English').fill('to cook');
  await dialog.getByRole('button', { name: 'Save' }).click();
  await expect(dialog.getByRole('alert')).toContainText('changed somewhere else');
  await expect(dialog.getByLabel('German')).toHaveValue('kochen');
  delete server.answers['/deck/update'];
  await dialog.getByRole('button', { name: 'Save' }).click();
  await expect(german(page).first()).toHaveText('kochen');
});

test('a deck that fails to load cannot be overwritten', async ({ page }) => {
  const server = await serve(page, { answers: { '/cards': { status: 500, json: { detail: 'Database is offline' } } } });
  await page.goto('/edit?deck=A1_Food');
  await expect(page.getByRole('alert')).toContainText('Database is offline');
  await expect(page.getByRole('button', { name: 'Add card' })).toHaveCount(0);
  delete server.answers['/cards'];
  await page.getByRole('button', { name: 'Reload' }).click();
  await expect(german(page)).toHaveCount(3);
  expect(server.posts).toEqual([]);
});

test('rename, delete and paste ask or check first', async ({ page }) => {
  const server = await serve(page);
  await page.goto('/edit?deck=A1_Food');
  await page.getByRole('button', { name: 'Paste a list' }).click();
  const dialog = page.getByRole('dialog');
  await dialog.getByRole('textbox').fill('to drink; trinken\nbroken line');
  await expect(dialog.getByText('1 card ready')).toBeVisible();
  await expect(dialog.getByRole('button', { name: 'Add 1 card' })).toBeDisabled();
  await dialog.getByRole('textbox').fill('to drink; trinken\n"to go, to walk", gehen');
  await dialog.getByRole('button', { name: 'Add 2 cards' }).click();
  await expect(german(page)).toHaveCount(5);
  await expect(page.locator('.card-rows small').last()).toHaveText('to go, to walk');

  await page.getByRole('button', { name: 'Rename' }).click();
  await dialog.getByLabel('Deck name').fill('Essen & Käse');
  await dialog.getByRole('button', { name: 'Rename' }).click();
  await expect(dialog).toHaveCount(0);
  const renamed = server.posts.find(([path]) => path === '/deck/rename')[1];
  expect(renamed.old_name).toBe('A1_Food');
  expect(renamed.new_name).toMatch(/^[A-Za-z0-9_-]+$/);

  await page.getByRole('button', { name: 'Delete deck' }).click();
  await dialog.getByRole('button', { name: 'Keep it' }).click();
  expect(server.posts.some(([path]) => path === '/deck/delete')).toBe(false);
  await page.getByRole('button', { name: 'Delete deck' }).click();
  await dialog.getByRole('button', { name: 'Delete deck' }).click();
  await page.waitForURL('**/library#decks');
  expect(server.posts.at(-1)).toEqual(['/deck/delete', { name: renamed.new_name }]);
});

test('a new deck keeps the text when the name is taken', async ({ page }) => {
  const server = await serve(page, { answers: { '/deck/create': { status: 409, json: { detail: 'You already have a deck with this name. Choose another one.' } } } });
  await page.goto('/create');
  await page.getByLabel('Deck name').fill('Essen');
  const text = page.getByRole('textbox', { name: 'Cards' });
  await text.fill('das Brot\tthe bread');
  await page.getByLabel('German comes first').check();
  await page.getByRole('button', { name: 'Create deck' }).click();
  await expect(page.getByRole('alert')).toContainText('already have a deck');
  await expect(text).toHaveValue('das Brot\tthe bread');
  delete server.answers['/deck/create'];
  await page.getByRole('button', { name: 'Create deck' }).click();
  await page.waitForURL('**/library#decks');
  expect(server.posts.at(-1)[1]).toMatchObject({ name: 'Essen', data: expect.stringMatching(/the bread.*das Brot/) });
});

test('flashcards bring missed cards back and end with a summary', async ({ page }) => {
  const server = await serve(page);
  await page.goto('/?mode=flash&deck=A1_Food');
  const prompt = page.locator('.prompt h2');
  const answer = async key => {
    const word = await prompt.textContent();
    await page.keyboard.press('Space');
    await expect(page.locator('.prompt p')).toBeVisible();
    await page.keyboard.press(key);
    return word;
  };
  await expect(prompt).toBeVisible();
  const missed = await answer('ArrowLeft');
  await expect(prompt).not.toHaveText(missed);
  await page.getByRole('button', { name: 'Previous' }).click();
  await expect(prompt).toHaveText(missed);
  await answer('ArrowLeft');
  for (const progress of ['1 / 3', '2 / 3']) {
    await expect(prompt).not.toHaveText(missed);
    await answer('ArrowRight');
    await expect(page.locator('.practice-progress span')).toHaveText(progress);
  }
  await expect(prompt).toHaveText(missed);
  await answer('ArrowRight');
  await expect(page.getByText('Deck finished!')).toBeVisible();
  await expect(page.locator('.summary-stats b').first()).toHaveText('2');
  await expect(page.locator('.missed li')).toHaveCount(1);
  await page.getByRole('button', { name: 'Practice missed words' }).click();
  await expect(prompt).toHaveText(missed);
  // Practice never changes the daily review.
  expect(server.posts).toEqual([]);
});

test('several decks can be practiced together', async ({ page }) => {
  await serve(page);
  await page.goto('/?mode=flash');
  const dialog = page.getByRole('dialog');
  await dialog.getByLabel('A1 Food').check();
  await dialog.getByLabel('Verbs').check();
  await dialog.getByRole('button', { name: 'Practice 2 decks' }).click();
  await expect(page.getByRole('heading', { name: '2 decks' })).toBeVisible();
  await expect(page.locator('.practice-progress span')).toHaveText('0 / 6');
  await expect(page).toHaveURL(/deck=A1_Food&deck=Verbs/);
});

test('spelling accepts close answers and lists missed words', async ({ page }) => {
  await serve(page);
  await page.goto('/spelling?deck=A1_Food');
  const input = page.getByLabel('German spelling');
  for (let i = 0; i < 3; i++) {
    const shown = await page.locator('.spelling h2').textContent();
    const word = words.find(item => item.en === shown);
    if (word.de === 'essen') await page.getByRole('button', { name: 'I don’t know' }).click();
    else {
      await input.fill(word.de === 'der Käse' ? 'der kaese' : word.de);
      await page.getByRole('button', { name: 'Check' }).click();
    }
    await expect(page.locator('.verdict strong')).toHaveText({ 'das Brot': 'Correct!', 'der Käse': 'Correct! Watch the exact spelling:', essen: 'The answer is:' }[word.de]);
    await page.locator('.spelling > button.primary').click();
  }
  await expect(page.getByText('All words spelled!')).toBeVisible();
  await expect(page.locator('.missed li')).toHaveCount(1);
  await expect(page.locator('.missed')).toContainText('essen');
});

test('match counts wrong pairs and finishes', async ({ page }) => {
  await serve(page);
  await page.goto('/match?deck=A1_Food');
  const tile = name => page.getByRole('button', { name, exact: true });
  await tile('das Brot').click();
  await tile('to eat').click();
  await expect(page.locator('.tile.wrong')).toHaveCount(2);
  await expect(page.locator('.tile.wrong')).toHaveCount(0);
  for (const card of words) { await tile(card.de).click(); await tile(card.en).click(); }
  await expect(page.getByText('All pairs matched!')).toBeVisible();
  await expect(page.locator('.summary-stats b').first()).toHaveText('2');
});

test('example lines are replaced only after a confirmation', async ({ page }) => {
  await serve(page);
  const refreshes = [];
  page.on('request', request => { if (request.url().includes('refresh=1')) refreshes.push(request.url()); });
  await page.goto('/line?deck=A1_Food');
  await expect(page.locator('.line-list li')).toHaveCount(3);
  await page.getByRole('button', { name: 'New lines' }).click();
  await page.getByRole('button', { name: 'Cancel' }).click();
  expect(refreshes).toEqual([]);
  await page.getByRole('button', { name: 'New lines' }).click();
  await page.getByRole('button', { name: 'Create new lines' }).click();
  await expect(page.locator('.line-list li')).toHaveCount(3);
  expect(refreshes).toHaveLength(1);
});

test('the daily review can be finished early and continued', async ({ page }) => {
  await serve(page, { answers: { '/review': { json: { now: 10000, learned: 0, days: [1, 3], due: 96400, stage: 1,
    words: words.map((card, id) => ({ id: id + 1, ...card, due: 0, stage: 0 })) } } } });
  await page.goto('/');
  await page.getByRole('button', { name: 'Start', exact: true }).click();
  const prompt = page.locator('.prompt h2'), first = await prompt.textContent();
  await page.keyboard.press('Space');
  await expect(page.locator('.prompt p')).toBeVisible();
  await page.keyboard.press('ArrowRight');
  await expect(prompt).not.toHaveText(first);
  await page.getByRole('button', { name: 'Finish' }).click();
  await expect(page.locator('.summary-stats b').first()).toHaveText('1');
  await page.getByRole('button', { name: 'Keep going' }).click();
  await expect(prompt).toBeVisible();
});
