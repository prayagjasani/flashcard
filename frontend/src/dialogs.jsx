import React from 'react';
import { Icon, Modal } from './ui';

const modes = [['Flashcards', '/?mode=flash&deck='], ['Learn', '/learn?deck='], ['Spelling', '/spelling?deck='], ['Match', '/match?deck='], ['Line', '/line?deck=']];

export function DeckDialog({ deck, onClose }) {
  const name = encodeURIComponent(deck);
  return <Modal title={deck} onClose={onClose}>
    <p className="muted">How would you like to practice?</p>
    <div className="study-modes">
      {modes.map(([label, url], i) => <a className={i === 0 ? 'primary' : 'secondary'} key={label} href={url + name}>{label}<Icon name="arrow"/></a>)}
      <a className="secondary" href={'/edit?deck=' + name}>Edit deck<Icon name="edit"/></a>
    </div>
  </Modal>;
}
