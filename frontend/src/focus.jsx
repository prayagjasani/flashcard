import React, { useEffect, useRef, useState } from 'react';
import './focus.css';

export default function Focus() {
  const [minutes, setMinutes] = useState(1);
  const [deadline, setDeadline] = useState(null);
  const [remaining, setRemaining] = useState(60);
  const surface = useRef(null);
  const running = deadline !== null;
  const total = minutes * 60;
  const phase = remaining <= 10 ? 'red' : remaining <= total / 2 ? 'yellow' : 'green';

  function start(value = minutes) {
    setMinutes(value);
    setRemaining(value * 60);
    setDeadline(Date.now() + value * 60000);
  }

  useEffect(() => {
    if (deadline === null) return;
    const update = () => setRemaining(Math.max(0, Math.ceil((deadline - Date.now()) / 1000)));
    update();
    const timer = window.setInterval(update, 200);
    document.addEventListener('visibilitychange', update);
    window.addEventListener('pageshow', update);
    return () => {
      clearInterval(timer);
      document.removeEventListener('visibilitychange', update);
      window.removeEventListener('pageshow', update);
    };
  }, [deadline]);

  useEffect(() => {
    if (!running) return;
    const previousOverflow = document.body.style.overflow;
    document.body.style.overflow = 'hidden';
    surface.current?.focus();
    return () => { document.body.style.overflow = previousOverflow; };
  }, [running]);

  if (!running) return <>
    <study-navigation page="focus" />
    <main id="ui-main" className="focus-setup" tabIndex="-1">
      <span className="focus-eyebrow">A little nudge back to now</span>
      <div className="focus-symbol" aria-hidden="true">◎</div>
      <h1>Find your focus</h1>
      <p>Drifted into thought? Let a little color bring you back.</p>
      <fieldset className="focus-durations">
        <legend>Choose your check-in interval</legend>
        <div>{[1, 2, 3, 4, 5].map(value =>
          <button key={value} onClick={() => start(value)} aria-label={`Start ${value} minute focus timer`}>
            <span>{value}</span><small>{value === 1 ? 'minute' : 'minutes'}</small>
          </button>
        )}</div>
      </fieldset>
      <div className="focus-guide">
        <p><i className="focus-dot green" />Green <span>Settle into your work.</span></p>
        <p><i className="focus-dot yellow" />Yellow <span>Halfway. Gently check in.</span></p>
        <p><i className="focus-dot red" />Red <span>Last 10 seconds. Tap anywhere to begin again.</span></p>
      </div>
      <p className="focus-footnote">The screen stays red until you tap. Come back at your own pace.</p>
    </main>
  </>;

  const message = phase === 'red' ? 'Come back to now.' : phase === 'yellow' ? 'Still with your work?' : 'One thing at a time.';
  return <main id="ui-main" ref={surface} tabIndex="0"
    className={`focus-session focus-${phase}`} data-phase={phase}
    aria-label="Focus timer. When red, tap anywhere or press Enter or Space to restart."
    onClick={() => { if (phase === 'red') start(); }}
    onKeyDown={event => {
      if (event.target === event.currentTarget && (event.key === 'Enter' || event.key === ' ')) {
        event.preventDefault();
        if (phase === 'red') start();
      }
    }}>
    <header className="focus-session-header">
      <span>◎ Focus <span className="focus-interval">/ {minutes} min</span></span>
      <button className="focus-end" onClick={event => { event.stopPropagation(); setDeadline(null); }}>End session</button>
    </header>
    <div className="focus-center">
      <p className="focus-phase-label" role="status">{phase === 'red' ? 'Time to reconnect' : phase === 'yellow' ? 'Halfway check-in' : 'Focus time'}</p>
      <div className="focus-clock" role="timer" aria-label="Time remaining">
        {Math.floor(remaining / 60)}:{String(remaining % 60).padStart(2, '0')}
      </div>
      <h1>{message}</h1>
      <p className="focus-hint">{phase === 'red' ? 'Tap anywhere to restart' : 'Let your attention rest on what matters.'}</p>
    </div>
    <div className="focus-session-footer">
      <div className="focus-track" aria-hidden="true"><span style={{ width: `${remaining / total * 100}%` }} /></div>
      <p>{phase === 'red' ? 'A fresh start is just a tap away.' : 'Green → yellow → red. Tap when it turns red.'}</p>
    </div>
  </main>;
}
