import { readFileSync } from 'node:fs';
import { test, expect } from '@playwright/test';

async function start(page) {
  await page.getByRole('button', {name: 'Start', exact: true}).click();
}

for (const width of [390, 1280]) {
  test('review at ' + width, async ({ page }, info) => {
    await page.setViewportSize({ width, height: 850 });
    const data = { now: 10000, learned: 5, days: [1,3,7,14,30,60], words: [
      { id: 1, de: 'Danke', en: 'Thanks', due: 0, stage: 0 },
      { id: 2, de: 'die Sonne', en: 'the sun', due: 9900, stage: 4,
        line_de: 'Die Sonne scheint heute.', line_en: 'The sun is shining today.' }
    ] };
    await page.route('**/review', route => {
      if (route.request().method() === 'GET') return route.fulfill({ json: data });
      expect(route.request().postDataJSON()).toEqual({ id: 2, due: 9900, elapsed_ms: expect.any(Number), missed: false });
      return route.fulfill({ json: { now: 10001, due: 2602001, stage: 5 } });
    });
    await page.goto('/static/react/index.html');
    await expect(page.locator('.welcome li')).toHaveText(['1to review', '1new word']);
    await expect(page.locator('.prompt')).toHaveCount(0);
    await expect(page.locator('.mascot')).toHaveCount(0);
    // Start must be reachable without scrolling, on small phones too.
    for (const height of width === 390 ? [667, 850] : [850]) {
      await page.setViewportSize({ width: height === 667 ? 375 : width, height });
      const button = await page.getByRole('button', {name: 'Start', exact: true}).boundingBox();
      const bar = await page.getByRole('navigation', {name: 'Main navigation'}).boundingBox();
      expect(button.y + button.height).toBeLessThanOrEqual(bar.y);
      await page.waitForTimeout(500);
      await page.screenshot({path: info.outputPath('welcome-' + height + '.png')});
    }
    await start(page);
    await expect(page.locator('.welcome')).toHaveCount(0);
    await expect(page.locator('.prompt h2')).toHaveText('die Sonne');
    await expect(page.getByText('the sun')).toHaveCount(0);
    await expect(page.getByRole('button', {name:/example/i})).toHaveCount(0);
    await expect(page.getByText('Die Sonne scheint heute.')).toBeVisible();
    await expect(page.getByText('The sun is shining today.')).toHaveCount(0);
    await page.screenshot({path: info.outputPath('home.png')});
    await page.getByRole('button', {name:'Flip card'}).click({position:{x:40,y:80}});
    await expect(page.getByText('The sun is shining today.')).toBeVisible();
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
    await expect(page.getByText('Die Sonne scheint heute.')).toHaveCount(0);
    await page.route('**/review/1/example', route => route.fulfill({ json: { de: 'Danke', en: 'Thanks', line_de: 'Danke für alles!', line_en: 'Thanks for everything!' } }));
    await page.getByRole('button', {name:'Create line'}).click();
    await expect(page.getByText('Danke für alles!')).toBeVisible();
    await expect(page.getByText('Thanks for everything!')).toHaveCount(0);
    await expect(page.getByRole('button', {name:'Decks'})).toHaveCount(0);
    await expect(page.locator('.words')).toHaveCount(0);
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
  await expect(page.locator('.welcome')).toBeVisible();
  await page.clock.fastForward(60000);
  await start(page);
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

test('returning to the app loads another device’s review without a browser ID', async ({page}) => {
  const words = [
    {id: 1, de: 'Apfel', en: 'apple', stage: 0, due: 0},
    {id: 2, de: 'Baum', en: 'tree', stage: 0, due: 0},
  ];
  await page.route('**/review', route => {
    expect(route.request().headers()['x-learner']).toBeUndefined();
    return route.fulfill({ json: {words, learned: 5, now: 5000} });
  });
  await page.goto('/static/react/index.html');
  await start(page);
  await expect(page.locator('.prompt h2')).toHaveText('Apfel');
  words[0] = {...words[0], stage: 5, due: 8000};
  await page.evaluate(() => document.dispatchEvent(new Event('visibilitychange')));
  await expect(page.locator('.prompt h2')).toHaveText('Baum');
});

test('tapping German text plays it and swiping across it still grades', async ({page}) => {
  const posts = [], played = [];
  await page.route('**/tts?*', route => { played.push(new URL(route.request().url()).searchParams.get('text')); return route.abort(); });
  await page.route('**/review', route => {
    if (route.request().method() === 'GET') return route.fulfill({ json: { learned: 5, now: 5000, words: [
      { id: 1, de: 'der Baum', en: 'the tree', stage: 0, due: 0, line_de: 'Der Baum ist groß.', line_en: 'The tree is tall.' }] } });
    posts.push(route.request().postDataJSON());
    return route.fulfill({ json: { now: 5000, due: 91400, stage: 1 } });
  });
  await page.goto('/static/react/index.html');
  await start(page);
  await expect(page.getByRole('button', {name: /^Listen/})).toHaveCount(2);
  await expect.poll(() => [...played].sort()).toEqual(['Der Baum ist groß.', 'der Baum']);
  played.length = 0;
  await page.getByRole('button', {name: 'Listen: der Baum', exact: true}).click();
  await expect.poll(() => played).toContain('der Baum');
  await page.getByRole('button', {name: 'Listen: Der Baum ist groß.'}).click();
  await expect.poll(() => played).toContain('Der Baum ist groß.');
  await expect(page.locator('.prompt p')).toHaveCount(0);
  await page.locator('.card-surface').click({position: {x: 30, y: 60}});
  await expect(page.locator('.prompt p')).toHaveText('the tree');
  await page.waitForTimeout(400);
  const word = await page.locator('.prompt h2 button').boundingBox();
  const x = word.x + word.width / 2, y = word.y + word.height / 2, count = played.length;
  await page.mouse.move(x, y);
  await page.mouse.down();
  await page.mouse.move(x + 120, y, {steps: 6});
  await page.mouse.up();
  await expect.poll(() => posts.length).toBe(1);
  expect(posts[0].missed).toBe(false);
  expect(played).toHaveLength(count);
});

test('the next card is ready under the one being swiped', async ({page}, info) => {
  await page.setViewportSize({ width: 390, height: 850 });
  const words = [
    { id: 1, de: 'spülen', en: 'to wash up', stage: 0, due: 4000, line_de: 'Wir müssen das Geschirr gründlich vom Abendessen spülen.', line_en: 'x' },
    { id: 2, de: 'der Baum', en: 'the tree', stage: 2, due: 4500, line_de: 'Der Baum ist groß.', line_en: 'y' },
  ];
  let release;
  const wait = new Promise(resolve => { release = resolve; });
  await page.route('**/review', async route => {
    if (route.request().method() === 'GET') return route.fulfill({ json: { words, learned: 5, now: 5000 } });
    await wait;
    return route.fulfill({ json: { now: 5000, due: 91400, stage: 1 } });
  });
  await page.goto('/static/react/index.html');
  await start(page);
  const below = page.locator('.next-card');
  await expect(below).toContainText('der Baum');
  await expect(below).toContainText('Der Baum ist groß.');
  await expect(below).toContainText('1 due');
  await expect(below).not.toContainText('the tree');
  // At rest the front card must cover the next one completely.
  const pile = page.locator('.pile');
  await page.waitForTimeout(500);
  const covered = await pile.screenshot({ animations: 'disabled', path: info.outputPath('rest.png') });
  await below.evaluate(el => { el.style.visibility = 'hidden'; });
  const alone = await pile.screenshot({ animations: 'disabled' });
  await below.evaluate(el => { el.style.visibility = ''; });
  expect(await page.evaluate(async images => {
    const [one, two] = await Promise.all(images.map(async data => {
      const image = await createImageBitmap(await (await fetch('data:image/png;base64,' + data)).blob());
      const context = new OffscreenCanvas(image.width, image.height).getContext('2d');
      context.drawImage(image, 0, 0);
      // The middle holds all the text; card edges blend by a shade.
      return context.getImageData(20, 20, image.width - 40, image.height - 60).data;
    }));
    return one.reduce((count, value, i) => count + (Math.abs(value - two[i]) > 8), 0);
  }, [covered.toString('base64'), alone.toString('base64')])).toBe(0);
  await page.keyboard.press('Space');
  await expect(page.locator('.prompt p')).toBeVisible();
  await page.keyboard.press('ArrowRight');
  await page.waitForTimeout(100);
  await page.screenshot({path: info.outputPath('swiping.png')});
  await page.waitForTimeout(250);
  // Compare the text itself, since equal boxes can still hold shifted text.
  const place = locator => locator.evaluate(el => {
    const range = document.createRange();
    range.selectNodeContents(el);
    const { x, y, width, height } = range.getBoundingClientRect();
    return { x, y, width, height };
  });
  const before = await place(below.locator('h2 .spoken'));
  const line = await place(below.locator('.example .spoken'));
  await page.screenshot({path: info.outputPath('under.png')});
  release();
  await expect(page.locator('.prompt h2')).toHaveText('der Baum');
  await page.screenshot({path: info.outputPath('after.png')});
  for (const [old, now] of [[before, await place(page.locator('.prompt h2 .spoken'))], [line, await place(page.locator('.prompt .example .spoken'))]])
    for (const key of ['x', 'y', 'width', 'height']) expect(Math.abs(old[key] - now[key])).toBeLessThan(1);
  await expect(below).toHaveText('That was the last card!');
});

test('audio is downloaded one card ahead and played without another request', async ({page}) => {
  const words = [1, 2, 3, 4].map(id => ({ id, de: 'Wort' + id, en: 'word' + id, stage: 0, due: 0, line_de: 'Satz ' + id, line_en: 'Line ' + id }));
  const requests = [];
  await page.addInitScript(() => {
    window.sources = [];
    HTMLMediaElement.prototype.play = function () { window.sources.push(this.src); return Promise.resolve(); };
  });
  await page.route('**/tts?*', route => {
    requests.push(new URL(route.request().url()).searchParams.get('text'));
    return route.fulfill({ contentType: 'audio/mpeg', body: 'test audio' });
  });
  await page.route('**/review', route => route.request().method() === 'GET' ?
    route.fulfill({ json: { words, learned: 5, now: 5000 } }) : route.fulfill({ json: { now: 5000, due: 91400, stage: 1 } }));
  await page.goto('/static/react/index.html');
  await expect.poll(() => [...requests].sort()).toEqual(['Satz 1', 'Satz 2', 'Wort1', 'Wort2']);
  await start(page);
  await page.waitForTimeout(200);
  await page.getByRole('button', {name: 'Listen: Wort1'}).click();
  await page.getByRole('button', {name: 'Listen: Satz 1'}).click();
  await page.locator('.card-surface').click({position: {x: 30, y: 60}});
  await page.evaluate(() => document.activeElement.blur());
  await page.keyboard.press('ArrowRight');
  await expect(page.locator('.prompt h2')).toHaveText('Wort2');
  await expect.poll(() => [...requests].sort()).toEqual(['Satz 1', 'Satz 2', 'Satz 3', 'Wort1', 'Wort2', 'Wort3']);
  await page.getByRole('button', {name: 'Listen: Satz 2'}).click();
  const sources = await page.evaluate(() => window.sources);
  expect(sources).toHaveLength(3);
  for (const source of sources) expect(source).toMatch(/^blob:/);
  expect(requests).toHaveLength(6);
});

test('refreshing after Start keeps the card, its side and its time', async ({page}) => {
  const words = [1, 2].map(id => ({ id, de: 'Wort' + id, en: 'word' + id, stage: 0, due: 0, line_de: 'Satz ' + id, line_en: 'Line ' + id }));
  const posts = [];
  await page.route('**/review', route => {
    if (route.request().method() === 'GET') return route.fulfill({ json: { words, learned: 5, now: 5000 } });
    const post = route.request().postDataJSON();
    posts.push(post);
    Object.assign(words.find(w => w.id === post.id), { stage: 1, due: 91400 });
    return route.fulfill({ json: { now: 5000, due: 91400, stage: 1 } });
  });
  const prompt = page.locator('.prompt h2');
  await page.goto('/static/react/index.html');
  await page.reload();
  await expect(page.locator('.welcome')).toBeVisible();
  await start(page);
  await expect(prompt).toHaveText('Wort1');
  await page.waitForTimeout(1200);
  // A review that becomes due meanwhile must not replace the open card.
  words.push({ id: 3, de: 'Wort3', en: 'word3', stage: 1, due: 4000, line_de: 'Satz 3', line_en: 'Line 3' });
  for (let i = 0; i < 3; i++) {
    await page.reload();
    await expect(prompt).toHaveText('Wort1');
    await expect(page.locator('.prompt p')).toHaveCount(0);
  }
  await page.keyboard.press('Space');
  await expect(page.locator('.prompt p')).toHaveText('word1');
  await page.reload();
  await expect(page.locator('.prompt p')).toHaveText('word1');
  await expect(page.locator('.welcome')).toHaveCount(0);
  await page.keyboard.press('ArrowRight');
  await expect(prompt).toHaveText('Wort3');
  expect(posts[0].elapsed_ms).toBeGreaterThanOrEqual(1200);
  await page.reload();
  await expect(prompt).toHaveText('Wort3');
  await expect(page.locator('.prompt p')).toHaveCount(0);
  for (const word of ['Wort3', 'Wort2']) {
    await expect(prompt).toHaveText(word);
    await page.keyboard.press('Space');
    await expect(page.locator('.prompt p')).toBeVisible();
    await page.keyboard.press('ArrowRight');
  }
  await expect(page.getByText(/All caught up/)).toBeVisible();
  // The next round begins with the welcome screen again.
  words[0].due = 4000;
  await page.reload();
  await expect(page.locator('.welcome')).toBeVisible();
});

test('matching words share a color after the flip', async ({page}, info) => {
  await page.setViewportSize({ width: 390, height: 850 });
  const words = [
    { id: 1, de: 'anfangen', en: 'to start', stage: 2, due: 4000, line_de: 'Der Deutschkurs fängt morgen um neun Uhr an.', line_en: 'The German course starts tomorrow at nine o’clock.' },
    { id: 2, de: 'der Baum', en: 'the tree', stage: 0, due: 0, line_de: 'Der Baum ist groß.', line_en: 'The tree is tall.' }];
  const asked = [];
  await page.route('**/review', route => route.fulfill({ json: { words, learned: 5, now: 5000 } }));
  await page.route('**/review/colors', route => {
    asked.push(route.request().postDataJSON().ids);
    return route.fulfill({ json: { colors: [{ id: 1, pairs: [
      { de: ['Deutschkurs'], en: ['German course'] }, { de: ['fängt', 'an'], en: ['starts'] },
      { de: ['morgen'], en: ['tomorrow'] }, { de: ['um'], en: ['at'] }, { de: ['neun Uhr'], en: ['nine o’clock'] }] }] } });
  });
  await page.goto('/static/react/index.html');
  await start(page);
  await expect.poll(() => asked.length).toBe(1);
  await expect(page.locator('.match')).toHaveCount(0);
  await page.keyboard.press('Space');
  const texts = side => page.locator('.prompt .example ' + side + ' .match');
  await expect(texts('.spoken')).toHaveText(['Deutschkurs', 'fängt', 'morgen', 'um', 'neun Uhr', 'an']);
  await expect(texts('small')).toHaveText(['German course', 'starts', 'tomorrow', 'at', 'nine o’clock']);
  const color = locator => locator.evaluate(el => getComputedStyle(el).backgroundColor);
  const starts = await color(texts('small').nth(1));
  expect(await color(texts('.spoken').nth(1))).toBe(starts);
  expect(await color(texts('.spoken').nth(5))).toBe(starts);
  expect(await color(texts('.spoken').nth(0))).not.toBe(starts);
  await expect(page.locator('.prompt .example .spoken')).toHaveText(words[0].line_de);
  expect(asked).toEqual([[1, 2]]);
  await page.waitForTimeout(500);
  await page.screenshot({path: info.outputPath('colors.png')});
});

test('lines are created before their cards come up', async ({page}) => {
  const requests = [];
  const words = Array.from({length: 30}, (_, i) => ({ id: i + 1, de: 'Wort' + (i + 1), en: 'word' + (i + 1), stage: 0, due: 0 }));
  await page.route('**/review', route => route.request().method() === 'GET' ?
    route.fulfill({ json: { words, learned: 5, now: 5000 } }) : route.fulfill({ json: { now: 5000, due: 91400, stage: 1 } }));
  let release;
  const wait = new Promise(resolve => { release = resolve; });
  await page.route('**/review/examples', async route => {
    const { ids } = route.request().postDataJSON();
    requests.push(ids);
    await wait;
    await route.fulfill({ json: { lines: ids.map(id => ({ id, line_de: 'Satz ' + id, line_en: 'Line ' + id })) } });
  });
  await page.goto('/static/react/index.html');
  await start(page);
  await expect(page.getByRole('button', {name: 'Creating line…'})).toBeDisabled();
  release();
  await expect(page.getByText('Satz 1', {exact: true})).toBeVisible();
  expect(requests).toEqual([words.slice(0, 20).map(w => w.id)]);
  for (let i = 1; i <= 11; i++) {
    await expect(page.locator('.prompt h2')).toHaveText('Wort' + i);
    await expect(page.getByText('Satz ' + i, {exact: true})).toBeVisible();
    await page.keyboard.press('Space');
    await expect(page.locator('.prompt p')).toBeVisible();
    await page.keyboard.press('ArrowRight');
  }
  await expect(page.getByText('Satz 12', {exact: true})).toBeVisible();
  await expect.poll(() => requests.length).toBe(2);
  expect(requests[1]).toEqual(words.slice(20).map(w => w.id));
});

async function openLibrary(page, {hash = '', words, decks}) {
  await page.route('**/library', route => route.fulfill({ contentType: 'text/html', body: readFileSync('../static/react/index.html', 'utf8') }));
  await page.route('**/review', route => route.fulfill(words || { json: { now: 10000, learned: 5, skipped: 3, words: [
    { id: 1, de: 'Danke', en: 'Thanks', due: 0, stage: 0 },
    { id: 2, de: 'die Sonne', en: 'the sun', due: 2602001, stage: 5 },
    { id: 3, de: 'der Baum', en: 'the tree', due: 9000, stage: 2 },
  ] } }));
  await page.route('**/decks', route => route.fulfill(decks || { json: [{ name: 'Greetings' }, { name: 'A1 & Food' }] }));
  await page.goto('/library' + hash);
}

for (const width of [320, 390, 1280]) test('library words and decks at ' + width, async ({page}, info) => {
  await page.setViewportSize({ width, height: 850 });
  await openLibrary(page, {});
  await expect(page.locator('.level-title strong')).toHaveText(['New', 'Level 0', 'Level 1', 'Level 2', 'Level 3', 'Level 4', 'Learned']);
  await expect(page.locator('.level-title b')).toHaveText(['1', '0', '0', '1', '0', '0', '1']);
  await expect(page.locator('.words li')).toHaveCount(0);
  await expect(page.getByText('3 cards are not in daily review')).toBeVisible();
  await page.getByRole('button', {name: /^Level 2/}).click();
  await expect(page.locator('.words li')).toHaveText(['der Baumthe treeDue now']);
  await page.screenshot({path: info.outputPath('words.png'), fullPage: true});
  await page.getByRole('button', {name: /^Level 3/}).click();
  await expect(page.getByText('No words here yet.')).toBeVisible();
  await page.getByRole('button', {name: /^Learned/}).click();
  await expect(page.getByRole('region', {name: 'Learned'}).locator('li')).toContainText('die Sonne');
  await page.getByRole('searchbox').fill('thanks');
  await expect(page.locator('.level-title strong')).toHaveText(['New']);
  await expect(page.locator('.words li')).toContainText('Danke');
  await page.getByRole('searchbox').fill('other');
  await expect(page.getByText('No matching words.')).toBeVisible();

  await page.getByRole('button', {name: 'Decks', exact: true}).click();
  expect(new URL(page.url()).hash).toBe('#decks');
  await expect(page.locator('.deck-levels span')).toHaveText(['A1 Beginner1 deck', 'A2 ElementaryNo decks yet', 'B1 IntermediateNo decks yet', 'Other decks1 deck']);
  await page.screenshot({path: info.outputPath('levels.png')});
  await page.getByRole('link', {name: 'A1 Beginner'}).click();
  await expect(page.getByRole('link', {name: 'Add deck'})).toHaveAttribute('href', '/create');
  await expect(page.getByRole('link', {name: 'Edit A1 & Food'})).toHaveAttribute('href', '/edit?deck=A1%20%26%20Food');
  await page.screenshot({path: info.outputPath('decks.png')});
  expect(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth)).toBe(true);
  await page.getByRole('searchbox').fill('food');
  await expect(page.locator('.deck-list li')).toHaveCount(1);
  await page.getByRole('button', {name: 'A1 & Food'}).click();
  const links = page.getByRole('dialog').getByRole('link');
  await expect(links).toContainText(['Flashcards', 'Word list', 'Spelling', 'Match', 'Example lines', 'Edit deck']);
  await expect(links.nth(2)).toHaveAttribute('href', '/spelling?deck=A1%20%26%20Food');
  await page.screenshot({path: info.outputPath('dialog.png')});
  await page.getByRole('button', {name: 'Close dialog'}).click();
  await expect(page.getByRole('dialog')).toHaveCount(0);
});

test('library opens on decks and still works when words fail', async ({page}) => {
  await openLibrary(page, { hash: '#decks/Other', words: { status: 503, json: { detail: 'PostgreSQL is unavailable' } } });
  await expect(page.locator('.deck-list li')).toHaveCount(1);
  await expect(page.getByRole('alert')).toHaveCount(0);
  await page.getByRole('button', {name: 'My words'}).click();
  await expect(page.getByRole('alert')).toContainText('PostgreSQL is unavailable');
});

test('decks are grouped by language level', async ({page}) => {
  await openLibrary(page, { hash: '#decks', decks: { json: [
    { name: 'A1_Food', count: 8 }, { name: 'Verben_a1', count: 2 }, { name: 'B2-Arbeit', count: 1 },
    { name: 'Kitchen', count: 4, folder: 'A2/Haus' }, { name: 'Vitamin_B12', count: 3, folder: '' },
  ] } });
  const levels = page.locator('.deck-levels span'), names = page.locator('.deck-list .deck-open span');
  await expect(levels).toHaveText(['A1 Beginner2 decks', 'A2 Elementary1 deck', 'B1 IntermediateNo decks yet', 'B2 Upper intermediate1 deck', 'Other decks1 deck']);
  await page.getByRole('link', {name: 'A1 Beginner'}).click();
  await expect(page).toHaveURL(/#decks\/A1$/);
  await expect(names).toHaveText(['A1 Food8 cards', 'Verben a12 cards']);
  await page.goBack();
  await expect(levels).toHaveCount(5);
  await page.getByRole('link', {name: 'A2 Elementary'}).click();
  await expect(names).toHaveText(['Kitchen4 cards']);
  await page.reload();
  await expect(names).toHaveText(['Kitchen4 cards']);
  await page.getByRole('link', {name: 'Back to levels'}).click();
  await page.getByRole('link', {name: 'B1 Intermediate'}).click();
  await expect(page.getByText('No decks yet. Start a deck’s name with B1')).toBeVisible();
  await page.getByRole('link', {name: 'Back to levels'}).click();
  // Searching from the levels looks through every deck.
  await page.getByRole('searchbox').fill('i');
  await expect(names).toHaveText(['B2-Arbeit1 card', 'Kitchen4 cards', 'Vitamin B123 cards']);
});
