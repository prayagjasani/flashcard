// Moves between the screens of this app without loading the page again.
// PDF, Video and Stories are separate pages and still open the normal way.
import { useEffect, useState } from 'react';
import { flushSync } from 'react-dom';

const SCREENS = ['/', '/library', '/books', '/streaks', '/create', '/edit', '/learn', '/spelling', '/match', '/line'];
const here = () => location.pathname + location.search;
let show = () => {};
let current = here(), address = location.href;

// A screen with unsaved text sets this, as the browser only asks when the whole page closes.
let unsaved = null;
export function askBeforeLeaving(check) { unsaved = check; return () => { if (unsaved === check) unsaved = null; }; }
const mayLeave = () => !unsaved?.() || confirm('Leave without saving? The text you entered will be lost.');

export function navigate(href, { replace = false } = {}) {
  const url = new URL(href, location.href);
  if (!mayLeave()) return;
  history[replace ? 'replaceState' : 'pushState'](null, '', url);
  open();
  window.scrollTo(0, 0);
}

function open() {
  current = here();
  address = location.href;
  // Drawn at once, so the browser can return to the old scroll position after Back.
  flushSync(() => show({ id: Math.random() }));
}

document.addEventListener('click', event => {
  const link = event.target.closest?.('a[href]');
  if (!link || event.defaultPrevented || event.button || event.ctrlKey || event.metaKey || event.shiftKey || event.altKey ||
    link.hasAttribute('download') || (link.target && link.target !== '_self')) return;
  const url = new URL(link.href);
  if (url.origin !== location.origin || !SCREENS.includes(url.pathname)) return;
  // Moving inside a screen (#decks/A1) is left to the browser and that screen.
  if (url.hash && url.pathname + url.search === here()) return;
  event.preventDefault();
  navigate(url.href);
});

window.addEventListener('popstate', () => {
  if (here() === current) { address = location.href; return; }
  if (!mayLeave()) { history.pushState(null, '', address); return; }
  open();
});

export function useRoute() {
  const [route, setRoute] = useState({ id: 0 });
  useEffect(() => { show = setRoute; return () => { show = () => {}; }; }, []);
  return route.id;
}
