export async function request(path, options = {}) {
  const response = await fetch(path, { cache: 'no-store', ...options }).catch(() => {
    throw new Error('Can’t reach the app’s server. Check your connection and try again.');
  });
  const data = await response.json().catch(() => ({}));
  if (!response.ok) {
    throw new Error(typeof data.detail === 'string' ? data.detail : 'Something went wrong. Please try again.');
  }
  return data;
}

export const post = (path, body, method = 'POST') => request(path, {
  method, headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(body),
});

// Deck names are stored without spaces or umlauts, because they are also file names.
export const deckTitle = name => name.replace(/_+/g, ' ').trim() || name;
const LETTERS = { ä: 'ae', ö: 'oe', ü: 'ue', Ä: 'Ae', Ö: 'Oe', Ü: 'Ue', ß: 'ss' };
export const deckKey = title => title.trim().replace(/[äöüÄÖÜß]/g, letter => LETTERS[letter])
  .replace(/[^a-zA-Z0-9_-]+/g, '_').slice(0, 50);

// The language level is written in the deck's name ("A1_Food") or in the folder it was imported from.
export const LEVELS = { A1: 'Beginner', A2: 'Elementary', B1: 'Intermediate', B2: 'Upper intermediate', C1: 'Advanced', C2: 'Proficient' };
const levelIn = text => /(?:^|[^a-z0-9])([abc][12])(?![a-z0-9])/i.exec(text || '')?.[1].toUpperCase();
export const deckLevel = deck => levelIn(deck.name) || levelIn(deck.folder) || 'Other';
export const levelLink = level => '/library#decks' + (level ? '/' + level : '');

// The level that was open last in this tab, so leaving a deck returns there.
export function rememberLevel(level) {
  try { sessionStorage.setItem('deck-level', level); } catch { /* Back then opens the list of levels. */ }
}
export function lastLevelLink() {
  try { return levelLink(sessionStorage.getItem('deck-level')); } catch { return levelLink(); }
}

export const deckLink = (path, deck) => path + (path.includes('?') ? '&' : '?') + 'deck=' + encodeURIComponent(deck);

const quoted = value => '"' + value.replaceAll('"', '""') + '"';
export const toCsv = cards => cards.map(card => quoted(card.en) + ',' + quoted(card.de)).join('\n');

// Splits one pasted line at a tab, semicolon or comma, respecting quotes.
function splitLine(line) {
  const mark = ['\t', ';', ','].find(char => line.replace(/"(?:[^"]|"")*"/g, '').includes(char));
  if (!mark) return [line];
  const cells = [''];
  let inside = false;
  for (const char of line) {
    if (char === '"') { inside = !inside; cells[cells.length - 1] += char; }
    else if (char === mark && !inside) cells.push('');
    else cells[cells.length - 1] += char;
  }
  return cells.map(cell => cell.trim().replace(/^"([\s\S]*)"$/, '$1').replaceAll('""', '"').trim());
}

// Returns the cards in pasted text and the lines that could not be read.
export function readCards(text, germanFirst = false) {
  const cards = [], problems = [];
  text.replace(/^\ufeff/, '').split(/\r?\n/).forEach((line, i) => {
    if (!line.trim()) return;
    const cells = splitLine(line);
    if (cells.length !== 2 || !cells[0] || !cells[1]) problems.push({ number: i + 1, line: line.trim() });
    else cards.push(germanFirst ? { de: cells[0], en: cells[1] } : { en: cells[0], de: cells[1] });
  });
  return { cards, problems };
}
