import React, { useEffect, useLayoutEffect, useRef, useState } from 'react';

export default function SwipeCard({ card, due, learned, paused, busy, onSave, onFlip, speak, audioError }) {
  const panel = useRef(null);
  const clock = useRef({ total: 0, start: null });
  const drag = useRef(null);
  const locked = useRef(false);
  const [elapsed, setElapsed] = useState(null);
  const [offset, setOffset] = useState(0);
  const [leaving, setLeaving] = useState(0);
  const flipped = elapsed !== null;

  useLayoutEffect(() => {
    if (paused || flipped) return;
    const timer = clock.current;
    function stop() {
      if (timer.start !== null) timer.total += performance.now() - timer.start;
      timer.start = null;
    }
    function sync() {
      const bounds = panel.current.getBoundingClientRect();
      const center = bounds.top + bounds.height / 2;
      if (document.hidden || center < 0 || center > window.innerHeight) stop();
      else if (timer.start === null) timer.start = performance.now();
    }
    sync();
    document.addEventListener('visibilitychange', sync);
    window.addEventListener('scroll', sync, { passive: true });
    window.addEventListener('resize', sync);
    return () => {
      stop();
      document.removeEventListener('visibilitychange', sync);
      window.removeEventListener('scroll', sync);
      window.removeEventListener('resize', sync);
    };
  }, [paused, flipped]);

  function advance(direction = 0) {
    if (paused || busy || locked.current) return;
    if (!flipped) {
      const { total, start } = clock.current;
      setElapsed(Math.round(total + (start === null ? 0 : performance.now() - start)));
      onFlip();
      return;
    }
    if (!direction) return;
    locked.current = true;
    setLeaving(direction);
    onSave(elapsed, direction < 0);
  }

  useEffect(() => {
    function key(event) {
      if (event.repeat || event.altKey || event.metaKey || event.ctrlKey ||
          event.target.closest('button, a, input, dialog, textarea, select')) return;
      if ([' ', 'Enter', 'ArrowRight', 'ArrowLeft'].includes(event.key)) {
        event.preventDefault();
        advance(event.key === 'ArrowLeft' ? -1 : event.key === 'ArrowRight' ? 1 : 0);
      }
    }
    window.addEventListener('keydown', key);
    return () => window.removeEventListener('keydown', key);
  });

  function down(e) {
    if (busy || !e.isPrimary || e.button !== 0) return;
    drag.current = { x: e.clientX, id: e.pointerId };
    e.currentTarget.setPointerCapture(e.pointerId);
  }
  function move(e) {
    if (drag.current?.id === e.pointerId) setOffset(e.clientX - drag.current.x);
  }
  function release(e) {
    if (drag.current?.id !== e.pointerId) return;
    const distance = e.clientX - drag.current.x;
    drag.current = null;
    setOffset(0);
    if (Math.abs(distance) >= 55) advance(Math.sign(distance));
    else if (Math.abs(distance) < 9) advance();
  }
  const shift = leaving ? leaving * (window.innerWidth + 300) : offset;
  return <section className="swipe-area">
    <div className="pile" ref={panel}>
      <article className={'prompt' + (flipped ? ' revealed' : '') + (offset ? ' moving' : '')}
        style={{ transform: 'translateX(' + shift + 'px) rotate(' + shift / 22 + 'deg)' }}>
        <div className="meta"><span>{card.due ? 'Review' : 'New word'}</span>
          <span>{flipped ? (elapsed / 1000).toFixed(1) + ' s' : due + ' due'}</span></div>
        <div className="question" aria-live="polite">
          <button className="listen" aria-label="Listen in German" onClick={speak}>
            <svg width="26" height="26" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2" strokeLinecap="round" strokeLinejoin="round"><path d="M3 9h4l5-4v14l-5-4H3zM16 8q4 4 0 8M19 5q7 7 0 14"/></svg>
          </button>
          {audioError && <small role="alert">Audio unavailable. Try again.</small>}
          <h2 lang="de">{card.de}</h2>
          {flipped && <p>{card.en}</p>}
        </div>
        <div className="steps" aria-label={Math.min(card.stage, learned) + ' of ' + learned + ' reviews'}>
          {Array.from({ length: learned }, (_,i) => <i key={i} className={i < card.stage ? 'done' : ''}/>)}
        </div>
        <button className="card-surface" aria-label={flipped ? 'Swipe left for missed or right for correct' : 'Flip card'} disabled={busy}
          onPointerDown={down} onPointerMove={move} onPointerUp={release}
          onPointerCancel={() => { drag.current = null; setOffset(0); }}
          onClick={e => { if (!e.detail) advance(); }}
          onKeyDown={e => { if (['ArrowLeft', 'ArrowRight'].includes(e.key) && !e.repeat) { e.preventDefault(); advance(e.key === 'ArrowLeft' ? -1 : 1); } }}/>
        {flipped && Math.abs(offset) > 40 && <strong className={'stamp ' + (offset < 0 ? 'miss' : '')}>{offset < 0 ? '✕' : '✓'}</strong>}
      </article>
    </div>
    <div className="gesture" aria-live="polite">{busy ? 'Saving review…' : flipped ?
      <><span>✕ Swipe left · Missed</span><span>Correct · Swipe right ✓</span></> : 'Tap to flip'}</div>
  </section>;
}
