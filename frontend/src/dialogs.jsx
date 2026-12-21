import React, { useState } from 'react';
import { Icon, Modal } from './ui';

export function StudyPicker({ decks, initialDeck, onClose }) {
  const [selected, setSelected] = useState(initialDeck || '');
  const [query, setQuery] = useState('');
  const modes = [['Flashcards', '/?mode=flash&deck='], ['Learn', '/learn?deck='], ['Spelling', '/spelling?deck='], ['Match', '/match?deck='], ['Line', '/line?deck=']];
  return <Modal title={selected || 'Choose a deck'} onClose={onClose}>
    {selected ? <><p className="muted">How would you like to practice?</p><div className="study-modes">{modes.map(([label, url], i) => <a className={i === 0 ? 'primary' : 'secondary'} key={label} href={url + encodeURIComponent(selected)}>{label}<Icon name="arrow" /></a>)}</div><div className="section-header"><button className="text-button" onClick={() => setSelected('')}>Choose another deck</button><a className="text-button" href={`/edit?deck=${encodeURIComponent(selected)}`}>Edit deck</a></div></> : <>
      <label className="search"><Icon name="search" /><input autoFocus aria-label="Find a study deck" placeholder="Find a deck…" value={query} onChange={e => setQuery(e.target.value)} /></label>
      <div className="deck-picker">{decks.filter(d => d.name.toLowerCase().includes(query.toLowerCase())).map(d => <button className="picker-row" key={d.name} onClick={() => setSelected(d.name)}><span>{d.name}</span><Icon name="arrow" /></button>)}</div>
      {!decks.some(d => d.name.toLowerCase().includes(query.toLowerCase())) && <p className="empty">No decks found.</p>}
    </>}
  </Modal>;
}
