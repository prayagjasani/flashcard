import SwipeCard from './SwipeCard';
import React, { lazy, Suspense, useEffect, useRef, useState } from 'react';
import { createRoot } from 'react-dom/client';
import { request } from './library';
import { StudyPicker } from './dialogs';
import { Icon } from './ui';
import './styles.css';
import '../../static/css/app-theme.css';
import '../../static/js/app-shell.js';
import './review.css';

const Streaks = lazy(() => import('./streaks'));

function review(rating) {
  let profile = localStorage.getItem('reviewProfile');
  if (!profile) {
    // UUID accepts compact hexadecimal form, including on HTTP development hosts.
    profile = Array.from(crypto.getRandomValues(new Uint8Array(16)), byte => byte.toString(16).padStart(2, '0')).join('');
    localStorage.setItem('reviewProfile', profile);
  }
  return request('/review', {
    headers: { 'X-Learner': profile, 'Content-Type': 'application/json' },
    method: rating ? 'POST' : 'GET', body: JSON.stringify(rating),
  });
}

function WordList({ data, now, current }) {
  const [learned, setLearned] = useState(false);
  const [query, setQuery] = useState('');
  const [limit, setLimit] = useState(30);
  const known = data.words.filter(w => w.stage >= data.learned).length;
  const matches = data.words.filter(w => (w.stage >= data.learned) === learned &&
    (w.de + ' ' + w.en).toLowerCase().includes(query.trim().toLowerCase()));
  function status(w) {
    if (!w.due) return 'New';
    if (w.due <= now) return 'Due now';
    return new Date(w.due * 1000).toLocaleString(undefined, { month: 'short', day: 'numeric', hour: 'numeric', minute: '2-digit' });
  }
  return <section className="words">
    <h2>My words</h2>
    <div className="lists">{['Still learning', 'Learned'].map((label, i) =>
      <button key={label} aria-pressed={learned === !!i} onClick={() => { setLearned(!!i); setLimit(30); setQuery(''); }}>
        {label} <b>{i ? known : data.words.length - known}</b>
      </button>)}</div>
    <label className="search"><Icon name="search"/><input type="search" aria-label="Search words" placeholder="Search German or English" value={query} onChange={e => { setQuery(e.target.value); setLimit(30); }}/></label>
    {!matches.length && <p className="empty">{query ? 'No matching words.' : learned ? 'Words move here after five successful reviews in a row.' : 'No words left to learn.'}</p>}
    <ul>{matches.slice(0, limit).map(w => <li key={w.id}>
      <span className="check">{learned ? '✓' : ''}</span>
      <span><strong lang="de">{w.de}</strong><small>{w.id === current ? 'On the card' : w.en}</small></span>
      <span className="due">{status(w)}</span>
    </li>)}</ul>
    {limit < matches.length && <button className="secondary" onClick={() => setLimit(limit + 30)}>Show more</button>}
  </section>;
}

function Review() {
  const [active, setActive] = useState(null);
  const [data, setData] = useState(null);
  const [shown, show] = useState(false);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState('');
  const [audioError, setAudioError] = useState(false);
  const [decks, setDecks] = useState(null);
  const [now, setNow] = useState(0);
  const audio = useRef(null);
  const offset = useRef(0);

  function sync(serverTime) {
    offset.current = serverTime - Date.now() / 1000;
    setNow(serverTime);
  }
  async function load() {
    setError('');
    setData(null);
    setActive(null);
    try {
      const result = await review();
      if (!Array.isArray(result.words)) throw new Error('Unable to load your words.');
      sync(result.now);
      setData(result);
      show(false);
    } catch (e) { setError(e.message); }
  }
  useEffect(() => {
    load();
    const timer = setInterval(() => setNow(Date.now() / 1000 + offset.current), 15000);
    function restore(e) { if (e.persisted) load(); }
    window.addEventListener('pageshow', restore);
    return () => { clearInterval(timer); window.removeEventListener('pageshow', restore); };
  }, []);

  const words = data?.words || [];
  const due = words.filter(w => w.due && w.due <= now).sort((a,b) => a.due - b.due);
  const next = due[0] || words.find(w => !w.due);
  // Keep the displayed prompt stable if another review comes due mid-answer.
  const card = active || next;
  useEffect(() => {
    if (!active && next) setActive(next);
  }, [active, next]);

  async function grade(elapsed_ms, missed) {
    setBusy(true);
    try {
      const [result] = await Promise.all([
        review({ id: card.id, due: card.due, missed, elapsed_ms: missed ? undefined : elapsed_ms }),
        new Promise(resolve => setTimeout(resolve, 240)),
      ]);
      sync(result.now);
      setData({ ...data, words: words.map(w => w.id === card.id ? { ...w, stage: result.stage, due: result.due } : w) });
      audio.current?.pause();
      setAudioError(false);
      show(false);
      setActive(null);
    } catch (e) { setError(e.message); }
    finally { setBusy(false); }
  }
  function speak() {
    audio.current?.pause();
    const player = new Audio('/tts?lang=de&text=' + encodeURIComponent(card.de));
    audio.current = player;
    setAudioError(false);
    player.play().catch(() => { if (player === audio.current) setAudioError(true); });
  }
  return <><study-navigation page="library"/><main id="ui-main" className="review">
    <header><h1>Daily review</h1>
      <button className="secondary" onClick={() => request('/decks').then(setDecks).catch(e => setError(e.message))}><Icon name="cards"/>Decks</button>
      <a href="/create" aria-label="Add deck"><Icon name="plus"/></a>
    </header>
    {error ? <p role="alert">{error} <button className="secondary" onClick={load}>Reload</button></p> :
      !data ? <p role="status">Loading your words…</p> : card ? <>
      <SwipeCard key={card.id} card={card} due={due.length} learned={data.learned}
        paused={!!decks} busy={busy} onSave={grade} onFlip={() => show(true)}
        speak={speak} audioError={audioError}/>
    </> : <p className="empty">{words.length ? 'All caught up! Next review ' + new Date(Math.min(...words.map(w => w.due))*1000).toLocaleString() : 'Add a deck to start learning.'}</p>}
    {data && <WordList data={data} now={now} current={!shown && card?.id}/>}
    {decks && <StudyPicker decks={decks} onClose={() => setDecks(null)}/>}
  </main></>;
}

function App() {
  if (location.pathname === '/streaks') return <><study-navigation page="streaks"/><Streaks/></>;
  return <Review/>;
}
createRoot(document.getElementById('root')).render(<Suspense fallback={<p className="empty">Loading…</p>}><App/></Suspense>);
