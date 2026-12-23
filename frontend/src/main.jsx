import SwipeCard from './SwipeCard';
import Summary from './Summary';
import { Icon } from './ui';
import React, { lazy, Suspense, useEffect, useRef, useState } from 'react';
import { createRoot } from 'react-dom/client';
import { request } from './library';
import { clearSession, isSame, readSession, saveSession } from './session';
import { audioSource, preloadAudio } from './audio';
import './styles.css';
import '../../static/css/app-theme.css';
import '../../static/js/app-shell.js';
import './review.css';

const Streaks = lazy(() => import('./streaks'));
const Books = lazy(() => import('./books'));
const Library = lazy(() => import('./words'));
const Practice = lazy(() => import('./practice'));
const Editor = lazy(() => import('./editor'));

function review(rating) {
  return request('/review', {
    headers: { 'Content-Type': 'application/json' },
    method: rating ? 'POST' : 'GET', body: JSON.stringify(rating),
  });
}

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

function Review() {
  const [started, setStarted] = useState(() => !!readSession());
  const [active, setActive] = useState(null);
  const [data, setData] = useState(null);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState('');
  const [audioError, setAudioError] = useState(false);
  const [now, setNow] = useState(0);
  const audio = useRef(null);
  const offset = useRef(0);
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
  async function load(background = false) {
    if (saving.current) return;
    const requestId = ++revision.current;
    setError('');
    if (!background) {
      setData(null);
      setActive(null);
    }
    try {
      const result = await review();
      if (requestId !== revision.current) return;
      if (!Array.isArray(result.words)) throw new Error('Unable to load your words.');
      sync(result.now);
      setData(result);
      const current = displayed.current;
      if (!background || !current || !result.words.some(w => w.id === current.id && w.due === current.due)) {
        const saved = readSession();
        setActive(result.words.find(w => isSame(saved, w) && w.due <= result.now) || null);
        setAudioError(false);
        audio.current?.pause();
      }
    } catch (e) { if (requestId === revision.current) setError(e.message); }
  }
  useEffect(() => {
    load();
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
      // Reloading the words drops the colors, so allow asking for them again.
      ids.forEach(id => { if (found.has(id)) colorsRequested.current.delete(id); });
    }).catch(() => {});
  }, [data, card]);

  useEffect(() => {
    // Keep the word and line ready for this card and the one after it.
    if (card && !document.hidden) preloadAudio([card, following].flatMap(w => w ? [w.de, w.line_de] : []));
  }, [data, card, following?.id, following?.line_de]);

  async function grade(elapsed_ms, missed) {
    ++revision.current;
    saving.current = true;
    setBusy(true);
    try {
      const [result] = await Promise.all([
        review({ id: card.id, due: card.due, missed, elapsed_ms: missed ? undefined : elapsed_ms }),
        new Promise(resolve => setTimeout(resolve, 240)),
      ]);
      sync(result.now);
      setData(old => ({ ...old, words: old.words.map(w => w.id === card.id ? { ...w, stage: result.stage, due: result.due } : w) }));
      setAnswers(old => [...old, { card, missed }]);
      audio.current?.pause();
      setAudioError(false);
      setActive(null);
    } catch (e) { setError(e.message); }
    finally { saving.current = false; setBusy(false); }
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
  return <><study-navigation page="learn"/><main id="ui-main" className="review">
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
  </main></>;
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

function App() {
  if (location.pathname === '/streaks') return <><study-navigation page="streaks"/><Streaks/></>;
  if (location.pathname === '/library') return <><study-navigation page="library"/><Library/></>;
  if (location.pathname === '/books') return <><study-navigation page="books"/><Books/></>;
  const query = new URLSearchParams(location.search), deck = query.get('deck') || '';
  const page = location.pathname.slice(1);
  const mode = page ? page : query.get('mode') === 'learn' ? 'learn' : query.has('mode') || deck ? 'flash' : '';
  if (['flash', 'learn', 'spelling', 'match', 'line'].includes(mode)) return <><study-navigation page="library"/><Practice mode={mode} deck={deck}/></>;
  if (['create', 'edit'].includes(mode)) return <><study-navigation page="library"/><Editor mode={mode} deck={deck}/></>;
  return <Review/>;
}
createRoot(document.getElementById('root')).render(<Guard><Suspense fallback={<p className="empty">Loading…</p>}><App/></Suspense></Guard>);
