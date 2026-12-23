import SwipeCard from './SwipeCard';
import Summary from './Summary';
import { Icon } from './ui';
import React, { useEffect, useRef, useState } from 'react';
import { createRoot } from 'react-dom/client';
import { request } from './library';
import { clearSession, isSame, readSession, saveSession } from './session';
import { audioSource, preloadAudio } from './audio';
import { forget, load as loadData, patch, peek, warmUp } from './store';
import { useRoute } from './router';
import './styles.css';
import '../../static/css/app-theme.css';
import '../../static/js/app-shell.js';
import './review.css';

// The code of the other screens is fetched right after the first one, so opening them never waits.
const files = { streaks: () => import('./streaks'), books: () => import('./books'), library: () => import('./words'),
  practice: () => import('./practice'), editor: () => import('./editor') };
const views = {}, coming = {};
function getView(name) {
  return coming[name] ||= files[name]().then(file => { views[name] = file.default; })
    .catch(error => { delete coming[name]; throw error; });
}
// React's own lazy() holds a new screen back for 300 ms after showing "Loading…".
function Screen({ name, ...props }) {
  const [state, setState] = useState({});
  useEffect(() => { if (!views[name]) getView(name).then(() => setState({ ready: true }), error => setState({ error })); }, [name]);
  if (state.error) throw state.error;
  const View = views[name];
  return View ? <View {...props}/> : <p className="empty">Loading…</p>;
}

const review = rating => request('/review', {
  headers: { 'Content-Type': 'application/json' }, method: 'POST', body: JSON.stringify(rating),
});
// Keeps what is known about the words up to date for every screen.
const updateWords = (change, now) => patch('/review', data => ({ ...data, words: data.words.map(change),
  ...(now && { now, offset: now - Date.now() / 1000 }) }));

// Lines are created in one batch before the cards that need them come up.
const LOOK_AHEAD = 10, BATCH = 20;

const places = [['/streaks', 'flame', 'orange', 'Streaks'], ['/books', 'book', 'red', 'Books'], ['/library#decks', 'cards', 'blue', 'Decks']];
const Shortcuts = () => <nav className="shortcuts" aria-label="More to do">{places.map(([href, icon, color, label]) =>
  <a key={href} href={href}><i className={'badge ' + color}><Icon name={icon}/></i><span>{label}</span><Icon name="next"/></a>)}</nav>;

// "today at 18:30", "tomorrow at 09:00" or "3 January at 09:00".
function when(seconds, now) {
  const date = new Date(seconds * 1000), today = new Date(now * 1000);
  const days = Math.round((new Date(date).setHours(0, 0, 0, 0) - today.setHours(0, 0, 0, 0)) / 86400000);
  const day = days === 0 ? 'today' : days === 1 ? 'tomorrow' : date.toLocaleDateString(undefined, { day: 'numeric', month: 'long' });
  return day + ' at ' + date.toLocaleTimeString(undefined, { hour: '2-digit', minute: '2-digit' });
}

function Home({ children }) {
  return <section className="welcome">
    <p className="home-date">{new Date().toLocaleDateString(undefined, { weekday: 'long', day: 'numeric', month: 'long' })}</p>
    <h1 lang="de">Willkommen</h1>
    <div className="today">{children}</div>
    <Shortcuts/>
  </section>;
}

function Welcome({ due, fresh, onStart }) {
  const count = (number, label) => <li><b>{number}</b>{label}</li>;
  return <Home>
    <h2>Today’s practice</h2>
    <p>{due ? 'Review these words first, then learn new ones.' : 'All reviews are done. Learn some new words.'}</p>
    <ul>{count(due, 'to review')}{count(fresh, fresh === 1 ? 'new word' : 'new words')}</ul>
    <button className="primary" onClick={onStart}>Start</button>
  </Home>;
}

// The card that was open before a refresh or a visit to another screen.
function savedCard(data, now) {
  const saved = readSession();
  return data.words.find(w => isSame(saved, w) && w.due <= now) || null;
}

function Review() {
  const [started, setStarted] = useState(() => !!readSession());
  const [data, setData] = useState(() => peek('/review') || null);
  const [active, setActive] = useState(() => data && savedCard(data, Date.now() / 1000 + data.offset));
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState('');
  const [audioError, setAudioError] = useState(false);
  const offset = useRef(data?.offset || 0);
  const [now, setNow] = useState(() => data ? Date.now() / 1000 + data.offset : 0);
  const audio = useRef(null);
  const refreshing = useRef(false), missedRefresh = useRef(false), mounted = useRef(true);
  const revision = useRef(0);
  const saving = useRef(false);
  const displayed = useRef(null);
  const requested = useRef(new Set());
  const preparing = useRef(false);
  const colorsRequested = useRef(new Set());
  const [creating, setCreating] = useState([]);
  const [answers, setAnswers] = useState([]);
  const [finished, setFinished] = useState(false);

  function sync(serverTime) {
    offset.current = serverTime - Date.now() / 1000;
    setNow(serverTime);
  }
  async function load(background = false, force = true) {
    if (saving.current) { missedRefresh.current = true; return; }
    const requestId = ++revision.current;
    setError('');
    if (!background) {
      setData(null);
      setActive(null);
    }
    refreshing.current = true;
    try {
      const result = await loadData('/review', { force });
      if (requestId !== revision.current) return;
      const time = Date.now() / 1000 + result.offset;
      sync(time);
      setData(result);
      const current = displayed.current;
      if (!background || !current || !result.words.some(w => w.id === current.id && w.due === current.due)) {
        setActive(savedCard(result, time));
        setAudioError(false);
        audio.current?.pause();
      }
    } catch (e) { if (requestId === revision.current) setError(e.message); }
    finally { if (requestId === revision.current) refreshing.current = false; }
  }
  useEffect(() => {
    load(!!data, false);
    const timer = setInterval(() => setNow(Date.now() / 1000 + offset.current), 15000);
    function restore(e) { if (e.persisted) load(true); }
    function resume() { if (!document.hidden) load(true); }
    // A page prepared in the background may predate the Start tap.
    function shown() { setStarted(!!readSession()); }
    document.addEventListener('prerenderingchange', shown);
    document.addEventListener('visibilitychange', resume);
    window.addEventListener('pageshow', restore);
    return () => {
      clearInterval(timer);
      mounted.current = false;
      ++revision.current;
      audio.current?.pause();
      document.removeEventListener('prerenderingchange', shown);
      document.removeEventListener('visibilitychange', resume);
      window.removeEventListener('pageshow', restore);
    };
  }, []);

  const words = data?.words || [];
  const due = words.filter(w => w.due && w.due <= now).sort((a,b) => a.due - b.due);
  const next = due[0] || words.find(w => !w.due);
  // Keep the displayed prompt stable if another review comes due mid-answer.
  const card = active || next;
  // The card underneath: the same choice, made without the current card.
  const dueAfter = due.filter(w => w.id !== card?.id);
  const following = dueAfter[0] || words.find(w => !w.due && w.id !== card?.id);
  useEffect(() => {
    displayed.current = card;
    if (!active && next) setActive(next);
  }, [active, next, card]);

  useEffect(() => {
    if (!started || finished || !data) return;
    if (card) saveSession(card);
    else clearSession();
  }, [started, finished, data, card]);

  useEffect(() => {
    // Skip prerendered and hidden pages so unopened screens never use the API.
    if (!card || preparing.current || document.hidden) return;
    const later = words.filter(w => w.due > now).sort((a, b) => a.due - b.due);
    const upcoming = [card, ...[...due, ...words.filter(w => !w.due), ...later].filter(w => w.id !== card.id)];
    const missing = w => !w.line_de && !requested.current.has(w.id);
    if (!upcoming.slice(0, LOOK_AHEAD).some(missing)) return;
    const ids = upcoming.filter(missing).slice(0, BATCH).map(w => w.id);
    // Each card is tried once per visit; "Create line" stays available after a failure.
    ids.forEach(id => requested.current.add(id));
    preparing.current = true;
    setCreating(ids);
    request('/review/examples', {
      method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ ids }),
    }).then(({ lines }) => {
      const found = new Map(lines.map(line => [line.id, line]));
      const add = w => w && found.has(w.id) ? { ...w, ...found.get(w.id) } : w;
      setData(old => old && { ...old, words: old.words.map(add) });
      setActive(add);
      updateWords(add);
    }).catch(() => {}).finally(() => { preparing.current = false; setCreating([]); });
  }, [data, card, creating]);

  useEffect(() => {
    // Matching colors are prepared ahead too, once a card has its line.
    if (!card || document.hidden) return;
    const upcoming = [card, ...[...due, ...words.filter(w => !w.due)].filter(w => w.id !== card.id)];
    const missing = w => w.line_de && !w.pairs && !colorsRequested.current.has(w.id);
    if (!upcoming.slice(0, LOOK_AHEAD).some(missing)) return;
    const ids = upcoming.filter(missing).slice(0, BATCH).map(w => w.id);
    ids.forEach(id => colorsRequested.current.add(id));
    request('/review/colors', {
      method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ ids }),
    }).then(({ colors }) => {
      const found = new Map(colors.map(item => [item.id, item.pairs]));
      const add = w => w && found.has(w.id) ? { ...w, pairs: found.get(w.id) } : w;
      setData(old => old && { ...old, words: old.words.map(add) });
      setActive(add);
      updateWords(add);
      // Reloading the words drops the colors, so allow asking for them again.
      ids.forEach(id => { if (found.has(id)) colorsRequested.current.delete(id); });
    }).catch(() => {});
  }, [data, card]);

  useEffect(() => {
    // Keep the word and line ready for this card and the one after it.
    if (card && !document.hidden) preloadAudio([card, following].flatMap(w => w ? [w.de, w.line_de] : []));
  }, [data, card, following?.id, following?.line_de]);

  async function grade(elapsed_ms, missed) {
    // An older refresh must not undo this answer, so it is repeated afterwards.
    if (refreshing.current) { refreshing.current = false; missedRefresh.current = true; }
    ++revision.current;
    saving.current = true;
    setBusy(true);
    try {
      const [result] = await Promise.all([
        review({ id: card.id, due: card.due, missed, elapsed_ms: missed ? undefined : elapsed_ms }).then(result => {
          // Saved here, as the learner may already be on another screen.
          updateWords(w => w.id === card.id ? { ...w, stage: result.stage, due: result.due } : w, result.now);
          return result;
        }, error => { forget('/review'); throw error; }),
        new Promise(resolve => setTimeout(resolve, 240)),
      ]);
      sync(result.now);
      setData(old => ({ ...old, words: old.words.map(w => w.id === card.id ? { ...w, stage: result.stage, due: result.due } : w) }));
      setAnswers(old => [...old, { card, missed }]);
      audio.current?.pause();
      setAudioError(false);
      setActive(null);
    } catch (e) { setError(e.message); }
    finally {
      saving.current = false;
      setBusy(false);
      if (missedRefresh.current) { missedRefresh.current = false; if (mounted.current) load(true); }
    }
  }
  function speak(text) {
    audio.current?.pause();
    const player = new Audio(audioSource(text));
    audio.current = player;
    setAudioError(false);
    player.play().catch(() => { if (player === audio.current) setAudioError(true); });
  }
  // A word counts as right if its first answer in this session was right.
  const first = new Map();
  for (const answer of answers) if (!first.has(answer.card.id)) first.set(answer.card.id, answer);
  const missed = [...first.values()].filter(answer => answer.missed).map(answer => answer.card);
  const upcoming = words.filter(w => w.due > now).map(w => w.due).sort((a, b) => a - b);
  function leave() { audio.current?.pause(); clearSession(); setFinished(true); }
  function resume() { setAnswers([]); setFinished(false); setActive(null); setStarted(true); }
  const summary = <Summary title={card ? 'Good work!' : 'All caught up!'} right={first.size - missed.length} total={first.size} missed={missed} speak={speak}
    note={card ? due.length ? due.length + (due.length === 1 ? ' word is' : ' words are') + ' still waiting for review.' : 'All reviews are done. New words are ready when you are.' :
      upcoming.length ? 'Next review ' + when(upcoming[0], now) + '. ' + upcoming.filter(time => time <= now + 86400).length + ' in the next 24 hours.' : ''}
    onAgain={card ? resume : undefined} again="Keep going"><Shortcuts/></Summary>;
  return <main id="ui-main" className="review">
    {!finished && (error || !data || (started && card)) && <header><h1>Daily review</h1>{started && card && !error && <button className="secondary finish" disabled={busy} onClick={leave}>Finish</button>}</header>}
    {error ? <p role="alert">{error} <button className="secondary" onClick={() => load()}>Reload</button></p> :
      !data ? <p role="status">Loading your words…</p> : finished && words.length ? summary : card && !started ?
      <Welcome due={due.length} fresh={words.filter(w => !w.due).length}
        onStart={() => { setActive(null); setStarted(true); }}/> : card ? <>
      <SwipeCard key={card.id} card={card} due={due.length} next={following} nextDue={dueAfter.length} learned={data.learned}
        busy={busy} onSave={grade} creating={creating.includes(card.id)}
        speak={speak} audioError={audioError}/>
    </> : words.length ? summary :
      <Home><h2>Add your first deck</h2><p>Paste a list of German words to start learning.</p><a className="primary" href="/create">Add a deck</a></Home>}
  </main>;
}

// A screen that crashes or whose files cannot be downloaded says so instead of going blank.
class Guard extends React.Component {
  state = { failed: false };
  static getDerivedStateFromError() { return { failed: true }; }
  render() {
    return this.state.failed ? <main id="ui-main" className="review"><p className="empty" role="alert">This screen could not be opened. Check your connection.</p>
      <button className="primary wide" onClick={() => location.reload()}>Reload</button></main> : this.props.children;
  }
}

// Which screen this address shows, and which tab it belongs to.
function place() {
  const simple = { '/streaks': 'streaks', '/library': 'library', '/books': 'books' }[location.pathname];
  if (simple) return { page: simple, name: simple };
  const query = new URLSearchParams(location.search), deck = query.get('deck') || '';
  const page = location.pathname.slice(1);
  const mode = page ? page : query.get('mode') === 'learn' ? 'learn' : query.has('mode') || deck ? 'flash' : '';
  if (['flash', 'learn', 'spelling', 'match', 'line'].includes(mode)) return { page: 'library', name: 'practice', mode, deck };
  if (['create', 'edit'].includes(mode)) return { page: 'library', name: 'editor', mode, deck };
  return { page: 'learn' };
}

function App() {
  const visit = useRoute();
  const [{ page, name, mode, deck }, setPlace] = useState(place);
  const [shown, setShown] = useState(visit);
  // The address is read once per visit: screens may change its details while they are open.
  if (shown !== visit) { setShown(visit); setPlace(place()); }
  return <><study-navigation key={page} page={page}/><Guard key={visit}>{name ? <Screen name={name} mode={mode} deck={deck}/> : <Review/>}</Guard></>;
}

// The first screen's data is requested together with its code, not after it.
const first = place();
if (first.name) getView(first.name).catch(() => {});
for (const path of { streaks: ['/habits'], books: ['/api/books'], library: ['/review', '/decks'] }[first.name] || []) loadData(path).catch(() => {});
createRoot(document.getElementById('root')).render(<App/>);

// Afterwards everything the other tabs need is fetched once, while nothing else is going on.
async function prepareTabs() {
  warmUp();
  for (const name in files) await getView(name).catch(() => {});
}
const later = () => setTimeout(prepareTabs, 300);
const loaded = () => document.readyState === 'complete' ? later() : window.addEventListener('load', later, { once: true });
document.prerendering ? document.addEventListener('prerenderingchange', loaded, { once: true }) : loaded();
