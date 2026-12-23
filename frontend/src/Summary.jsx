import React from 'react';
import { Icon } from './ui';
import './summary.css';

const time = seconds => seconds < 60 ? seconds + ' s' : Math.floor(seconds / 60) + ' min ' + seconds % 60 + ' s';

// The end of any session: what went well, what to repeat, and where to go next.
export default function Summary({ title, right, total, seconds, missed = [], speak, note, onRetry, onAgain, again = 'Practice again', link, children }) {
  return <section className="summary" aria-label="Session summary">
    <i className="summary-mark"><Icon name="check"/></i>
    <h2>{title}</h2>
    {note && <p>{note}</p>}
    {total > 0 && <ul className="summary-stats">
      <li><b>{right}</b>right first time</li><li><b>{total - right}</b>to repeat</li>
      {seconds !== undefined && <li><b>{time(seconds)}</b>time</li>}
    </ul>}
    {missed.length > 0 && <div className="missed"><h3>Words to repeat</h3><ul>{missed.map(card => <li key={card.id}>
      <button className="heard" lang="de" onClick={() => speak(card.de)}><Icon name="sound"/><span>{card.de}</span></button><span>{card.en}</span></li>)}</ul></div>}
    <div className="summary-actions">
      {onRetry && missed.length > 0 && <button className="primary" onClick={onRetry}>Practice missed words</button>}
      {onAgain && <button className={onRetry && missed.length ? 'secondary' : 'primary'} onClick={onAgain}>{again}</button>}
      {link && <a className="secondary" href={link[1]}>{link[0]}</a>}
      {children}
    </div>
  </section>;
}
