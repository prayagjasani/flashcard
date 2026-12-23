import React from 'react';
import { Icon, Modal } from './ui';

import { deckTitle } from './library';

const modes = [['Flashcards', '/?mode=flash&deck=', 'Flip and swipe'], ['Word list', '/learn?deck=', 'Read, listen and cover'],
  ['Spelling', '/spelling?deck=', 'Write the German'], ['Match', '/match?deck=', 'Find the pairs'], ['Example lines', '/line?deck=', 'See words in sentences']];

export function DeckDialog({ deck, onClose }) {
  const name = encodeURIComponent(deck);
  return <Modal title={deckTitle(deck)} onClose={onClose}>
    <p className="muted">How would you like to practice?</p>
    <div className="study-modes">
      {modes.map(([label, url, note], i) => <a className={i === 0 ? 'primary' : 'secondary'} key={label} href={url + name}><span>{label}<small>{note}</small></span><Icon name="next"/></a>)}
      <a className="secondary" href={'/edit?deck=' + name}><span>Edit deck<small>Add, change or remove cards</small></span><Icon name="edit"/></a>
    </div>
  </Modal>;
}
