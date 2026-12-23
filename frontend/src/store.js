// Data shared by all screens: shown at once from the last answer, then refreshed quietly.
// Every change made in the app must go through patch() or forget(), so nothing old is shown.
import { useEffect, useState } from 'react';
import { request } from './library';

const FRESH = 60000; // A second visit within this time does not ask the server again.
const WARM = 600000; // Data saved this recently is good enough until its screen is opened.
const SAVE = 'data-v1:';
const MAIN = ['/review', '/decks', '/api/books', '/habits']; // Kept for the next start of the app.

const known = new Map(); // address -> { data, at, saved }
const flights = new Map(); // address -> request on its way
const watchers = new Map(); // address -> functions of the screens showing it

const valid = (path, data) => path === '/review' ? Array.isArray(data?.words) : path === '/habits' ? Array.isArray(data?.habits) :
  path.startsWith('/lines/') ? Array.isArray(data?.items) : Array.isArray(data);

function entry(path) {
  if (!known.has(path) && MAIN.includes(path)) {
    try {
      const old = JSON.parse(localStorage.getItem(SAVE + path));
      // Another tab, device or page may have changed this meanwhile, so it only bridges the first request.
      if (old && valid(path, old.data)) known.set(path, { ...old, saved: true });
    } catch { /* Damaged or blocked storage is the same as none. */ }
  }
  return known.get(path);
}
export const peek = path => entry(path)?.data;

const unsaved = new Set();
let timer;
function save() {
  clearTimeout(timer);
  timer = undefined;
  for (const path of unsaved) {
    const { data, at } = known.get(path) || {};
    try { if (data) localStorage.setItem(SAVE + path, JSON.stringify({ data, at })); } catch { try { localStorage.removeItem(SAVE + path); } catch { /* No storage. */ } }
  }
  unsaved.clear();
}
window.addEventListener('pagehide', save);
document.addEventListener('visibilitychange', () => { if (document.hidden) save(); });
window.addEventListener('storage', event => {
  // Another tab has newer data. Screens in this tab refresh when they are shown again.
  const path = event.key?.startsWith(SAVE) && event.key.slice(SAVE.length);
  if (path && !unsaved.has(path)) known.delete(path);
});

// Also used for what the server has just saved.
export function put(path, data, at = Date.now()) {
  known.set(path, { data, at });
  // Writing a long word list takes a moment, so it waits until the screen is drawn.
  if (MAIN.includes(path)) { unsaved.add(path); timer ??= setTimeout(save, 400); }
  watchers.get(path)?.forEach(show => show(data));
}

function prepare(path, data) {
  if (path !== '/review') return data;
  // Due times are compared with the server's clock, also while old data is shown.
  const colors = new Map((peek(path)?.words || []).filter(w => w.pairs).map(w => [w.id + w.line_de + w.line_en, w.pairs]));
  return { ...data, offset: data.now - Date.now() / 1000,
    words: data.words.map(w => !w.pairs && colors.has(w.id + w.line_de + w.line_en) ? { ...w, pairs: colors.get(w.id + w.line_de + w.line_en) } : w) };
}

// force asks the server even if the data is fresh. Equal requests at the same time are sent once.
export function load(path, { force = false, age = 0 } = {}) {
  const old = entry(path);
  if (!force && old && Date.now() - old.at < (age || (old.saved ? 0 : FRESH))) return Promise.resolve(old.data);
  if (flights.has(path)) return flights.get(path);
  // A page opened in the background by the browser waits until it is really shown.
  const ready = old && document.prerendering ? new Promise(resolve => document.addEventListener('prerenderingchange', resolve, { once: true })) : null;
  const flight = (ready ? ready.then(() => request(path)) : request(path)).then(result => {
    // Something was changed while this answer was on its way, so it may be old.
    if (flights.get(path) !== flight) return load(path, { force: true });
    flights.delete(path);
    if (!valid(path, result)) throw new Error('Unable to load this. Please try again.');
    const data = prepare(path, result);
    // An empty list of lines means they could not be created: ask again next time.
    if (!path.startsWith('/lines/') || data.items.some(item => item.line_de)) put(path, data, Date.now());
    return data;
  }, error => {
    if (flights.get(path) === flight) flights.delete(path);
    throw error;
  });
  flights.set(path, flight);
  return flight;
}

// Applies a change the server has confirmed. A request already on its way is not trusted anymore.
export function patch(path, change) {
  flights.delete(path);
  const old = entry(path);
  if (old) put(path, change(old.data), old.at);
}

// Drops everything that starts with these addresses, then fetches the main lists again once changes stop.
let renew;
export function forget(...starts) {
  for (const path of new Set([...known.keys(), ...flights.keys(), ...MAIN])) {
    if (!starts.some(start => path.startsWith(start))) continue;
    known.delete(path);
    flights.delete(path);
    unsaved.delete(path);
    try { localStorage.removeItem(SAVE + path); } catch { /* No storage. */ }
  }
  clearTimeout(renew);
  renew = setTimeout(() => {
    for (const path of ['/review', '/decks']) if (!document.hidden && !entry(path)) load(path).catch(() => {});
  }, 2500);
}

// Sends a change and forgets what it affects, also when the answer never arrived.
export async function change(send, ...starts) {
  try { return await send(); } finally { forget(...starts); }
}
export const CARDS = ['/review', '/decks', '/cards', '/lines/'];

export function useData(path) {
  const [data, setData] = useState(() => peek(path));
  const [error, setError] = useState('');
  function reload(force = true) {
    setError('');
    return load(path, { force }).then(setData, e => setError(e.message));
  }
  useEffect(() => {
    const show = value => { setData(value); setError(''); };
    if (!watchers.has(path)) watchers.set(path, new Set());
    watchers.get(path).add(show);
    reload(false);
    const resume = () => { if (!document.hidden) reload(); };
    const restore = event => { if (event.persisted) reload(); };
    document.addEventListener('visibilitychange', resume);
    window.addEventListener('pageshow', restore);
    return () => {
      watchers.get(path).delete(show);
      document.removeEventListener('visibilitychange', resume);
      window.removeEventListener('pageshow', restore);
    };
  }, [path]);
  return { data, error, reload };
}

// The PDF, Video and Stories pages show these lists first and refresh them when opened.
const LISTS = [['/pdfs', 'pdfs_cache', data => data], ['/pdf/folders', 'pdf_folders_cache', data => data.folders && { folders: data.folders }],
  ['/videos', 'videos_cache', data => data.videos], ['/stories/list', 'cached_stories', data => data.stories]];

export function warmUp() {
  const quiet = promise => promise.catch(() => {});
  for (const path of MAIN) quiet(load(path, { age: WARM }).then(data => {
    if (path === '/decks') for (const box of [sessionStorage, localStorage]) box.setItem('cached_decks_for_stories', JSON.stringify(data));
  }));
  try {
    if (Date.now() - Number(localStorage.getItem('lists-warm')) < WARM && LISTS.every(([, key]) => localStorage.getItem(key))) return;
    localStorage.setItem('lists-warm', String(Date.now()));
  } catch { return; }
  for (const [path, key, pick] of LISTS) quiet(fetch(path, { priority: 'low' }).then(response => response.ok ? response.json() : null).then(data => {
    const list = data && pick(data);
    if (!list) return;
    localStorage.setItem(key, JSON.stringify(list));
    if (key === 'cached_stories') sessionStorage.setItem(key, JSON.stringify(list));
  }));
}
