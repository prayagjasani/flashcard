import React, { useEffect, useMemo, useRef, useState } from 'react';
import SwipeCard from './SwipeCard';
import Summary from './Summary';
import { preloadAudio, useSpeaker } from './audio';
import { deckLink, deckTitle, lastLevelLink, request } from './library';
import { change, load as loadData, peek, useData } from './store';
import { clearSession } from './session';
import { Icon, Modal } from './ui';
import './review.css';
import './practice.css';

const SESSION = 'practice_session', ROUND = 5;
const LINES_AGE = 600000; // Lines only change here or when their deck is edited.

export function shuffled(list) {
  const result = [...list];
  for (let i = result.length - 1; i > 0; i--) {
    const j = Math.floor(Math.random() * (i + 1));
    [result[i], result[j]] = [result[j], result[i]];
  }
  return result;
}

// Loads the cards of one or more decks. Each card gets a key for this visit.
export function useCards(names) {
  const wanted = names.join('\n');
  const paths = wanted ? wanted.split('\n').map(name => deckLink('/cards', name)) : [];
  const revision = useRef(0), shown = useRef('');
  // The same cards keep their place, so a quiet refresh never restarts a session.
  function known() {
    const lists = paths.map(peek);
    if (!lists.length || !lists.every(Boolean)) return null;
    shown.current = JSON.stringify(lists);
    return lists.flat().map((card, id) => ({ ...card, id, due: 0, stage: 0 }));
  }
  const [state, setState] = useState(() => ({ cards: known(), error: '' }));
  function load(quiet) {
    const id = ++revision.current;
    if (!quiet) setState({ cards: null, error: '' });
    if (!wanted) return;
    Promise.all(paths.map(path => loadData(path, { force: !quiet }))).then(lists => {
      if (id !== revision.current || (quiet && shown.current === JSON.stringify(lists))) return;
      setState({ cards: known(), error: '' });
    }).catch(e => { if (id === revision.current) setState({ cards: null, error: e.message }); });
  }
  const opened = useRef(wanted);
  useEffect(() => {
    if (opened.current !== wanted) { opened.current = wanted; setState({ cards: known(), error: '' }); }
    load(paths.every(peek));
    return () => { ++revision.current; };
  }, [wanted]);
  return { ...state, load };
}

function stored(key, fallback = false) {
  try { return (localStorage.getItem(key) ?? String(fallback)) === 'true'; } catch { return fallback; }
}
function useSetting(key, fallback) {
  const [on, setOn] = useState(() => stored(key, fallback));
  return [on, value => { setOn(value); try { localStorage.setItem(key, String(value)); } catch { /* Kept for this visit. */ } }];
}

export function Header({ title, children }) {
  return <header className="deck-header">
    <a className="secondary round" href={lastLevelLink()} aria-label="Back to decks"><Icon name="back"/></a>
    <h1>{title}</h1>{children}
  </header>;
}

function Progress({ value, max, label }) {
  return <div className="practice-progress"><div role="progressbar" aria-label="Session progress" aria-valuemin="0" aria-valuemax={max} aria-valuenow={value}>
    <i style={{ width: (max ? value / max * 100 : 0) + '%' }}/></div><span>{label || value + ' / ' + max}</span></div>;
}

function Toggle({ checked, onChange, children }) {
  return <label className="toggle"><input type="checkbox" checked={checked} onChange={e => onChange(e.target.checked)}/>{children}</label>;
}

// Shared loading, error and empty states of every practice mode.
function Practice({ deck, name, children }) {
  const { cards, error, load } = useCards(deck ? [deck] : []);
  return <main id="ui-main" className="review practice">
    <Header title={deck ? deckTitle(deck) : name}/>
    {!deck ? <p className="empty">Choose a deck in your <a href="/library#decks">Library</a> to start.</p> :
      error ? <p role="alert">{error} <button className="secondary" onClick={() => load()}>Reload</button></p> :
      !cards ? <p role="status">Loading your cards…</p> :
      !cards.length ? <p className="empty">This deck has no cards yet. <a href={deckLink('/edit', deck)}>Add some</a>.</p> : children(cards)}
  </main>;
}

function useClock() {
  const start = useRef(Date.now());
  return { restart: () => { start.current = Date.now(); }, seconds: () => Math.round((Date.now() - start.current) / 1000) };
}

function DeckPicker({ chosen, onClose, onChoose }) {
  const { data: decks, error } = useData('/decks');
  const [picked, setPicked] = useState(new Set(chosen));
  function toggle(name) {
    setPicked(old => { const next = new Set(old); next.has(name) ? next.delete(name) : next.add(name); return next; });
  }
  return <Modal title="Choose decks" onClose={onClose}>
    {error && !decks ? <p role="alert">{error}</p> : !decks ? <p role="status">Loading your decks…</p> :
      <ul className="deck-picker">{decks.map(deck => <li key={deck.name}><Toggle checked={picked.has(deck.name)} onChange={() => toggle(deck.name)}>{deckTitle(deck.name)}</Toggle></li>)}</ul>}
    <div className="dialog-actions"><button className="primary" disabled={!picked.size} onClick={() => onChoose([...picked])}>
      Practice {picked.size === 1 ? '1 deck' : picked.size + ' decks'}</button></div>
  </Modal>;
}

export function Flashcards() {
  const [decks, setDecks] = useState(() => new URLSearchParams(location.search).getAll('deck').filter(Boolean));
  const [picking, setPicking] = useState(!decks.length);
  const { cards, error, load } = useCards(decks);
  const [lines, setLines] = useState(new Map());
  const [session, setSession] = useState(null);
  const [past, setPast] = useState([]);
  const [busy, setBusy] = useState(false);
  const [round, setRound] = useState(0);
  const [reverse, setReverse] = useSetting('englishFront');
  const [autoPlay, setAutoPlay] = useSetting('autoPlayEnabled');
  const { speak, stop, failed } = useSpeaker();
  const clock = useClock();

  function begin(list) {
    clearSession(SESSION);
    clock.restart();
    setPast([]);
    setRound(value => value + 1);
    setSession({ queue: shuffled(list), total: list.length, missed: [] });
  }
  useEffect(() => { setSession(null); if (cards?.length) begin(cards); }, [cards]);
  useEffect(() => {
    // Example lines are optional, so cards never wait for them.
    let current = true;
    setLines(new Map());
    for (const deck of decks) loadData(deckLink('/lines/generate', deck), { age: LINES_AGE }).then(({ items }) => {
      if (current) setLines(old => new Map([...old, ...(items || []).filter(item => item.line_de).map(item => [item.de + '\n' + item.en, item])]));
    }).catch(() => {});
    return () => { current = false; };
  }, [decks]);

  const queue = session?.queue || [];
  const withLine = card => card && { ...card, ...(({ line_de, line_en } = {}) => ({ line_de, line_en }))(lines.get(card.de + '\n' + card.en)) };
  const card = withLine(queue[0]), next = withLine(queue[1]);
  useEffect(() => { preloadAudio([card, next].flatMap(item => item ? [item.de, item.line_de] : [])); }, [card?.id, next?.id, card?.line_de, next?.line_de]);
  useEffect(() => { if (autoPlay && !reverse && card) speak(card.de); }, [round, card?.id, autoPlay, reverse]);

  function choose(names) {
    setPicking(false);
    setDecks(names);
    history.replaceState(history.state, '', '/?mode=flash' + names.map(name => '&deck=' + encodeURIComponent(name)).join(''));
  }
  async function grade(_, missed) {
    setBusy(true);
    await new Promise(resolve => setTimeout(resolve, 240));
    clearSession(SESSION);
    stop();
    setPast(old => [...old, session]);
    // Missed cards return at the end until each one was right.
    setSession({ ...session, queue: missed ? [...queue.slice(1), queue[0]] : queue.slice(1),
      missed: missed && !session.missed.some(item => item.id === queue[0].id) ? [...session.missed, queue[0]] : session.missed });
    setRound(value => value + 1);
    setBusy(false);
  }
  function back() {
    clearSession(SESSION);
    stop();
    setSession(past[past.length - 1]);
    setPast(past.slice(0, -1));
    setRound(value => value + 1);
  }
  const title = decks.length > 1 ? decks.length + ' decks' : decks.length ? deckTitle(decks[0]) : 'Flashcards';
  return <main id="ui-main" className="review practice">
    <Header title={title}><button className="secondary" onClick={() => setPicking(true)}><Icon name="cards"/>Decks</button></Header>
    {picking && <DeckPicker chosen={decks} onClose={() => setPicking(false)} onChoose={choose}/>}
    {!decks.length ? <p className="empty">Choose one or more decks to practice.</p> :
      error ? <p role="alert">{error} <button className="secondary" onClick={() => load()}>Reload</button></p> :
      !cards || (cards.length > 0 && !session) ? <p role="status">Loading your cards…</p> :
      !cards.length ? <p className="empty">No cards here yet. <a href={deckLink('/edit', decks[0])}>Add some</a>.</p> :
      !card ? <Summary title="Deck finished!" right={session.total - session.missed.length} total={session.total} seconds={clock.seconds()}
        missed={session.missed} speak={speak} onRetry={() => begin(session.missed)} onAgain={() => begin(cards)}/> : <>
        <Progress value={session.total - queue.length} max={session.total}/>
        <SwipeCard key={card.id + '-' + round + reverse} card={card} next={next} due={queue.length} nextDue={queue.length - 1} learned={0}
          unit=" left" label="Practice" session={SESSION} reverse={reverse} canCreate={false} busy={busy} onSave={grade}
          onFlip={() => { if (autoPlay && reverse) speak(card.de); }} speak={speak} audioError={failed}/>
        <div className="practice-tools">
          <button className="secondary" disabled={!past.length || busy} onClick={back}><Icon name="back"/>Previous</button>
          <button className="secondary" disabled={busy} onClick={() => begin(cards)}><Icon name="restart"/>Restart</button>
        </div>
        <div className="toggles"><Toggle checked={reverse} onChange={value => { clearSession(SESSION); setReverse(value); }}>English on the front</Toggle>
          <Toggle checked={autoPlay} onChange={setAutoPlay}>Play audio automatically</Toggle></div>
      </>}
  </main>;
}

function WordTable({ cards, deck }) {
  const [hidden, setHidden] = useState('');
  const [shown, setShown] = useState(new Set());
  const { speak, failed } = useSpeaker();
  function hide(side) { setHidden(side); setShown(new Set()); }
  const cover = (card, side) => hidden === side && !shown.has(card.id);
  const reveal = card => setShown(old => new Set(old).add(card.id));
  return <>
    <div className="lists sections">{[['', 'Show both'], ['de', 'Hide German'], ['en', 'Hide English']].map(([side, label]) =>
      <button key={side} aria-pressed={hidden === side} onClick={() => hide(side)}>{label}</button>)}</div>
    <p className="hint">{hidden ? 'Tap a covered word to check yourself.' : 'Tap a German word to hear it.'}</p>
    {failed && <p role="alert">Audio unavailable. Try again.</p>}
    <ul className="word-table">{cards.map(card => <li key={card.id}>
      {cover(card, 'de') ? <button className="covered" aria-label={'Show the German for ' + card.en} onClick={() => { reveal(card); speak(card.de); }}/> :
        <button className="heard" lang="de" onClick={() => speak(card.de)}><Icon name="sound"/><span>{card.de}</span></button>}
      {cover(card, 'en') ? <button className="covered" aria-label={'Show the English for ' + card.de} onClick={() => reveal(card)}/> : <span>{card.en}</span>}
    </li>)}</ul>
    <div className="practice-tools"><a className="secondary" href={deckLink('/edit', deck)}><Icon name="edit"/>Edit words</a>
      <a className="primary" href={deckLink('/?mode=flash', deck)}>Practice now</a></div>
  </>;
}

// Text in brackets is a note, and capitals or missing umlauts are only pointed out.
const plain = text => text.replace(/\s*[([{][^)\]}]*[)\]}]\s*/g, ' ').replace(/[.!?…]+$/, '').replace(/\s+/g, ' ').trim();
const loose = text => plain(text).toLowerCase().replace(/ß/g, 'ss').replace(/ä/g, 'ae').replace(/ö/g, 'oe').replace(/ü/g, 'ue');
const bare = text => plain(text).toLowerCase().replace(/ß/g, 'ss').normalize('NFD').replace(/[\u0300-\u036f]/g, '');
export function checkSpelling(typed, answer) {
  if (plain(typed) === plain(answer)) return 'exact';
  return loose(typed) === loose(answer) || bare(typed) === bare(answer) ? 'close' : 'wrong';
}

function Spelling({ cards, deck }) {
  const [queue, setQueue] = useState(() => shuffled(cards));
  const [index, setIndex] = useState(0);
  const [missed, setMissed] = useState([]);
  const [typed, setTyped] = useState('');
  const [result, setResult] = useState('');
  const { speak, stop, failed } = useSpeaker();
  const clock = useClock();
  const input = useRef(null), forward = useRef(null);
  const card = queue[index];
  useEffect(() => { if (card) preloadAudio([card.de]); if (!result) input.current?.focus(); else forward.current?.focus(); }, [card, result]);

  function begin(list) { clock.restart(); setQueue(shuffled(list)); setIndex(0); setMissed([]); setTyped(''); setResult(''); }
  function answer(value) {
    const outcome = checkSpelling(value, card.de);
    setResult(outcome);
    if (outcome === 'wrong') setMissed(old => [...old, card]);
    speak(card.de);
  }
  function submit(e) {
    e.preventDefault();
    if (typed.trim()) answer(typed);
  }
  function advance() { stop(); setTyped(''); setResult(''); setIndex(index + 1); }
  function insert(letter) {
    const { selectionStart: from, selectionEnd: to } = input.current;
    setTyped(typed.slice(0, from) + letter + typed.slice(to));
    requestAnimationFrame(() => { input.current?.focus(); input.current?.setSelectionRange(from + 1, from + 1); });
  }
  if (!card) return <Summary title="All words spelled!" right={queue.length - missed.length} total={queue.length} seconds={clock.seconds()} missed={missed}
    speak={speak} onRetry={() => begin(missed)} onAgain={() => begin(cards)} link={['Match these words', deckLink('/match', deck)]}/>;
  return <>
    <Progress value={index} max={queue.length}/>
    <section className="panel spelling" aria-label="Spelling">
      <small>Write this in German</small>
      <h2>{card.en}</h2>
      <button type="button" className="listen" onClick={() => speak(card.de)}><Icon name="sound"/>Listen</button>
      <form onSubmit={submit}>
        <input ref={input} aria-label="German spelling" lang="de" value={typed} readOnly={!!result} onChange={e => setTyped(e.target.value)}
          placeholder="Type the German word" autoComplete="off" autoCorrect="off" autoCapitalize="off" spellCheck="false"/>
        {!result && <><div className="letters" aria-label="German letters">{[...'äöüß'].map(letter =>
          <button type="button" key={letter} onClick={() => insert(letter)}>{letter}</button>)}</div>
          <button className="primary" disabled={!typed.trim()}>Check</button>
          <button type="button" className="quiet" onClick={() => answer('')}>I don’t know</button></>}
      </form>
      <div role="status">{result && <div className={'verdict ' + (result === 'wrong' ? 'bad' : 'good')}>
        <strong>{result === 'exact' ? 'Correct!' : result === 'close' ? 'Correct! Watch the exact spelling:' : 'The answer is:'}</strong>
        {result !== 'exact' && <span lang="de">{card.de}</span>}
      </div>}</div>
      {result && <button ref={forward} className="primary" onClick={advance}>{index + 1 < queue.length ? 'Next word' : 'Finish'}</button>}
      {failed && <small role="alert">Audio unavailable. Try again.</small>}
    </section>
  </>;
}

// Splits cards into rounds in which no German or English text appears twice.
export function makeRounds(cards) {
  const rounds = [];
  for (const card of shuffled(cards)) {
    const fits = list => list.length < ROUND && !list.some(other => other.de.toLowerCase() === card.de.toLowerCase() || other.en.toLowerCase() === card.en.toLowerCase());
    const round = rounds.find(fits);
    round ? round.push(card) : rounds.push([card]);
  }
  return rounds.map(list => ({ left: list, right: shuffled(list) }));
}

function Match({ cards, deck }) {
  const [rounds, setRounds] = useState(() => makeRounds(cards));
  const [turn, setTurn] = useState(0);
  const [done, setDone] = useState([]);
  const [picked, setPicked] = useState({});
  const [wrong, setWrong] = useState(null);
  const [missed, setMissed] = useState([]);
  const [audioOnly, setAudioOnly] = useSetting('matchAudioOnly');
  const { speak, failed } = useSpeaker();
  const clock = useClock();
  const timer = useRef(null);
  useEffect(() => () => clearTimeout(timer.current), []);
  const round = rounds[turn];
  const total = useMemo(() => rounds.reduce((sum, item) => sum + item.left.length, 0), [rounds]);
  useEffect(() => { if (round) preloadAudio(round.left.map(card => card.de)); }, [round]);

  function begin(list) { clock.restart(); setRounds(makeRounds(list)); setTurn(0); setDone([]); setPicked({}); setWrong(null); setMissed([]); }
  function pick(side, card) {
    if (wrong || done.includes(card.id)) return;
    if (side === 'left') speak(card.de);
    const next = { ...picked, [side]: picked[side]?.id === card.id ? null : card };
    if (!next.left || !next.right) return setPicked(next);
    setPicked({});
    if (next.left.id === next.right.id) {
      const matched = [...done, card.id];
      setDone(matched);
      if (round.left.every(item => matched.includes(item.id))) timer.current = setTimeout(() => setTurn(turn + 1), 500);
      return;
    }
    setMissed(old => old.some(item => item.id === next.left.id) ? old : [...old, next.left]);
    setWrong(next);
    timer.current = setTimeout(() => setWrong(null), 600);
  }
  if (!round) return <Summary title="All pairs matched!" right={total - missed.length} total={total} seconds={clock.seconds()} missed={missed}
    speak={speak} onRetry={() => begin(missed)} onAgain={() => begin(cards)} link={['Spell these words', deckLink('/spelling', deck)]}/>;
  const tile = (side, card, content, label) => <button key={card.id} className={'tile' + (done.includes(card.id) ? ' done' : wrong?.[side]?.id === card.id ? ' wrong' : '')}
    lang={side === 'left' ? 'de' : 'en'} aria-label={label} aria-pressed={picked[side]?.id === card.id} disabled={done.includes(card.id)} onClick={() => pick(side, card)}>{content}</button>;
  return <>
    <Progress value={done.length} max={total}/>
    <p className="hint">Tap a German word and its meaning.</p>
    <div className="pairs">
      <div>{round.left.map((card, i) => audioOnly && !done.includes(card.id) ? tile('left', card, <Icon name="sound"/>, 'Listen to word ' + (i + 1)) : tile('left', card, card.de))}</div>
      <div>{round.right.map(card => tile('right', card, card.en))}</div>
    </div>
    {failed && <p role="alert">Audio unavailable. Try again.</p>}
    <div className="toggles"><Toggle checked={audioOnly} onChange={setAudioOnly}>Listen instead of reading</Toggle></div>
  </>;
}

export function Lines({ deck }) {
  const [items, setItems] = useState(null);
  const [error, setError] = useState('');
  const [asking, setAsking] = useState(false);
  const { speak, failed } = useSpeaker();
  function load(refresh) {
    setAsking(false);
    setItems(null);
    setError('');
    const path = deckLink('/lines/generate', deck);
    // New lines replace the saved ones, so what was known about them is dropped.
    (refresh ? change(() => request(deckLink('/lines/generate?refresh=1', deck)), path) : loadData(path, { age: LINES_AGE }))
      .then(result => setItems(result.items || [])).catch(e => setError(e.message));
  }
  useEffect(() => { if (deck) load(); }, [deck]);
  const ready = (items || []).filter(item => item.line_de);
  function download() {
    const quoted = value => '"' + (value || '').replaceAll('"', '""') + '"';
    const rows = [['German', 'English', 'German line', 'English line'], ...ready.map(item => [item.de, item.en, item.line_de, item.line_en])];
    const url = URL.createObjectURL(new Blob(['\ufeff' + rows.map(row => row.map(quoted).join(',')).join('\r\n')], { type: 'text/csv' }));
    Object.assign(document.createElement('a'), { href: url, download: deck + '_lines.csv' }).click();
    setTimeout(() => URL.revokeObjectURL(url), 1000);
  }
  return <main id="ui-main" className="review practice">
    <Header title={deck ? deckTitle(deck) : 'Example lines'}/>
    {!deck ? <p className="empty">Choose a deck in your <a href="/library#decks">Library</a> to start.</p> :
      error ? <p role="alert">{error} <button className="secondary" onClick={() => load()}>Reload</button></p> :
      !items ? <div className="making" role="status"><Icon name="story"/><h2>Getting your example lines…</h2><p>New decks can take a minute.</p></div> : <>
        <p className="hint">{ready.length ? 'Tap German text to hear it.' : ''}</p>
        {failed && <p role="alert">Audio unavailable. Try again.</p>}
        {!ready.length && <p className="empty">No lines could be created right now. Try again later.</p>}
        <ul className="line-list">{ready.map((item, i) => <li key={i}>
          <button className="heard" lang="de" onClick={() => speak(item.line_de)}><Icon name="sound"/><span>{item.line_de}</span></button>
          <p>{item.line_en}</p>
          <small><button lang="de" onClick={() => speak(item.de)}>{item.de}</button> · {item.en}</small>
        </li>)}</ul>
        {ready.length < items.length && ready.length > 0 && <p className="hint">{items.length - ready.length} of {items.length} words have no line yet.</p>}
        <div className="practice-tools"><button className="secondary" onClick={() => setAsking(true)}><Icon name="restart"/>New lines</button>
          {ready.length > 0 && <button className="secondary" onClick={download}><Icon name="download"/>Save as CSV</button>}</div>
      </>}
    {asking && <Modal title="Create new lines?" onClose={() => setAsking(false)}>
      <p>The current lines of this deck will be replaced. This can take a minute.</p>
      <div className="dialog-actions"><button className="secondary" onClick={() => setAsking(false)}>Cancel</button><button className="primary" onClick={() => load(true)}>Create new lines</button></div>
    </Modal>}
  </main>;
}

export default function PracticeScreen({ mode, deck }) {
  if (mode === 'flash') return <Flashcards/>;
  if (mode === 'line') return <Lines deck={deck}/>;
  const [name, Mode] = { learn: ['Word list', WordTable], spelling: ['Spelling', Spelling], match: ['Match', Match] }[mode];
  return <Practice deck={deck} name={name}>{cards => <Mode cards={cards} deck={deck}/>}</Practice>;
}
