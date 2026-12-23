import React, { useEffect, useState } from 'react';
import { deckLevel, deckTitle, LEVELS, levelLink, rememberLevel } from './library';
import { useData } from './store';
import { DeckDialog } from './dialogs';
import { Icon } from './ui';
import './words.css';

const PAGE = 30;
const sections = [['words', 'My words'], ['decks', 'Decks']];

function Search({ label, value, onChange }) {
  return <label className="search"><Icon name="search"/><input type="search" aria-label={label} placeholder={label} value={value} onChange={e => onChange(e.target.value)}/></label>;
}

function Level({ level, now, searching }) {
  const [opened, setOpened] = useState(false);
  const [limit, setLimit] = useState(PAGE);
  const open = searching || opened;
  function status(w) {
    if (!w.due) return 'New';
    if (w.due <= now) return 'Due now';
    return new Date(w.due * 1000).toLocaleString(undefined, { month: 'short', day: 'numeric', hour: 'numeric', minute: '2-digit' });
  }
  return <section className={'level' + (level.learned ? ' learned' : '')} aria-label={level.title}>
    <button className="level-title" aria-expanded={open} onClick={() => setOpened(!opened)} disabled={searching}>
      <span><strong>{level.title}</strong><small>{level.note}</small></span>
      <b>{level.words.length}</b><Icon name="down"/>
    </button>
    {open && (level.words.length ? <>
      <ul>{level.words.slice(0, limit).map(w => <li key={w.id}>
        <span><strong lang="de">{w.de}</strong><small>{w.en}</small></span>
        <span className="due">{status(w)}</span>
      </li>)}</ul>
      {limit < level.words.length && <button className="secondary" onClick={() => setLimit(limit + PAGE)}>Show more</button>}
    </> : <p className="empty">No words here yet.</p>)}
  </section>;
}

function Words({ data }) {
  const [query, setQuery] = useState('');
  const text = query.trim().toLowerCase();
  const found = data.words.filter(w => (w.de + ' ' + w.en).toLowerCase().includes(text));
  const at = stage => found.filter(w => w.due && w.stage === stage).sort((a, b) => a.due - b.due);
  const levels = [
    { title: 'New', note: 'Not studied yet', words: found.filter(w => !w.due) },
    { title: 'Level 0', note: 'Just started or missed', words: at(0) },
    ...Array.from({ length: data.learned - 1 }, (_, i) => (
      { title: 'Level ' + (i + 1), note: (i + 1) + ' of ' + data.learned + ' bars', words: at(i + 1) })),
    { title: 'Learned', note: 'All ' + data.learned + ' bars, of ' + data.words.length + ' words in total', learned: true,
      words: found.filter(w => w.due && w.stage >= data.learned).sort((a, b) => a.due - b.due) },
  ].filter(level => !text || level.words.length);
  return <section className="words" aria-label="My words">
    <Search label="Search German or English" value={query} onChange={setQuery}/>
    {!levels.length && <p className="empty">No matching words.</p>}
    {levels.map(level => <Level key={level.title} level={level} now={Date.now() / 1000 + data.offset} searching={!!text}/>)}
    {data.skipped > 0 && !text && <p className="skipped">{data.skipped} {data.skipped === 1 ? 'card is' : 'cards are'} not in daily review because {data.skipped === 1 ? 'it looks' : 'they look'} like a full sentence or grammar exercise. You can still practice from Decks.</p>}
  </section>;
}

// "#decks" shows the levels and "#decks/A1" the decks of one level, so the browser's Back button works too.
function place() {
  const [section, level] = location.hash.slice(1).split('/');
  return section === 'decks' ? { section, level: level in LEVELS || level === 'Other' ? level : '' } : { section: 'words', level: '' };
}

const amount = (number, word) => number + ' ' + word + (number === 1 ? '' : 's');

function Levels({ decks }) {
  const shown = [...Object.keys(LEVELS), 'Other'].map(level => ({ level, decks: decks.filter(d => deckLevel(d) === level) }))
    // The first three levels are always listed, the others once they have a deck.
    .filter(({ level, decks }) => decks.length || ['A1', 'A2', 'B1'].includes(level));
  return <ul className="deck-list deck-levels">{shown.map(({ level, decks }) => <li key={level}>
    <a className="deck-open" href={levelLink(level)}><b className="level-badge" aria-hidden="true">{level === 'Other' ? <Icon name="cards"/> : level}</b>
      <span>{level === 'Other' ? 'Other decks' : level + ' ' + LEVELS[level]}<small>{decks.length ? amount(decks.length, 'deck') : 'No decks yet'}</small></span><Icon name="next"/></a>
  </li>)}</ul>;
}

function Decks({ decks, level }) {
  const [query, setQuery] = useState('');
  const [selected, setSelected] = useState(null);
  useEffect(() => { setQuery(''); scrollTo(0, 0); rememberLevel(level); }, [level]);
  const text = query.trim().toLowerCase();
  const inside = level ? decks.filter(d => deckLevel(d) === level) : decks;
  const matches = inside.filter(d => (d.name + ' ' + deckTitle(d.name)).toLowerCase().includes(text));
  // Searching from the list of levels looks through every deck.
  const browsing = !level && !text && decks.length > 0;
  return <section aria-label="Decks">
    {level && <div className="level-header"><a className="secondary round" href={levelLink()} aria-label="Back to levels"><Icon name="back"/></a>
      <h2>{level === 'Other' ? 'Other decks' : level + ' ' + LEVELS[level]}</h2></div>}
    <a className="primary add-deck" href="/create"><Icon name="plus"/>Add deck</a>
    {inside.length > 0 && <Search label="Find a deck" value={query} onChange={setQuery}/>}
    {!matches.length && <p className="empty">{inside.length ? 'No matching decks.' : level in LEVELS ? 'No decks yet. Start a deck’s name with ' + level + ' to see it here.' : 'No decks yet.'}</p>}
    {browsing ? <Levels decks={decks}/> : <ul className="deck-list">{matches.map(d => <li key={d.name}>
      <button className="deck-open" onClick={() => setSelected(d.name)}><Icon name="cards"/><span>{deckTitle(d.name)}{d.count !== undefined && <small>{d.count} {d.count === 1 ? 'card' : 'cards'}</small>}</span></button>
      <a className="deck-edit" href={'/edit?deck=' + encodeURIComponent(d.name)} aria-label={'Edit ' + deckTitle(d.name)}><Icon name="edit"/></a>
    </li>)}</ul>}
    {selected && <DeckDialog deck={selected} onClose={() => setSelected(null)}/>}
  </section>;
}

export default function Library() {
  const [{ section, level }, setPlace] = useState(place);
  // Words and decks load separately so one failure never hides the other.
  const content = { words: useData('/review'), decks: useData('/decks') };
  useEffect(() => {
    function hash() { setPlace(place()); }
    window.addEventListener('hashchange', hash);
    return () => window.removeEventListener('hashchange', hash);
  }, []);

  function choose(key) {
    setPlace({ section: key, level: '' });
    // Keep the section when returning from the editor or a study mode.
    history.replaceState(history.state, '', '#' + key);
  }
  const { data, error, reload } = content[section];
  return <main id="ui-main" className="review word-library">
    <header><h1>Library</h1></header>
    <div className="lists sections">{sections.map(([key, label]) =>
      <button key={key} aria-pressed={section === key} onClick={() => choose(key)}>{label}</button>)}</div>
    {error && <p role="alert">{error} <button className="secondary" onClick={() => reload()}>Reload</button></p>}
    {data ? section === 'words' ? <Words data={data}/> : <Decks decks={data} level={level}/> :
      !error && <p role="status">Loading your {section}…</p>}
  </main>;
}
