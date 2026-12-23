import React, { useEffect, useLayoutEffect, useRef, useState } from 'react';
import { colored } from './colors';
import { request } from './library';
import { isSame, readSession, saveSession } from './session';
import { patch } from './store';

function Steps({ stage, learned }) {
  if (!learned) return <div/>;
  return <div className="steps" aria-label={Math.min(stage, learned) + ' of ' + learned + ' reviews'}>
    {Array.from({ length: learned }, (_, i) => <i key={i} className={i < stage ? 'done' : ''}/>)}
  </div>;
}

// Mirrors the front of the card so nothing changes when it becomes the active one.
function NextCard({ card, due, learned, unit, last, label, reverse, canCreate }) {
  return <div className="next-card" aria-hidden="true" inert>
    {card ? <>
      <div className="meta"><span>{label || (card.due ? 'Review' : 'New word')}</span><span>{due + unit}</span></div>
      <div className="question">
        <h2><span className="spoken" lang={reverse ? 'en' : 'de'}>{reverse ? card.en : card.de}</span></h2>
        {!reverse && <div className={'example' + (card.line_de?.length > 160 ? ' long' : '')}>{card.line_de ? <span><span className="spoken" lang="de">{card.line_de}</span></span> :
          canCreate && <span className="create-line">Create line</span>}</div>}
      </div>
      <Steps stage={card.stage} learned={learned}/>
    </> : <p className="last">{last}</p>}
  </div>;
}

export default function SwipeCard({ card, next, nextDue, due, learned, busy, onSave, speak, audioError, creating,
  session, unit = ' due', last = 'That was the last card!', label, reverse = false, canCreate = true, onFlip }) {
  const panel = useRef(null);
  // After a refresh, continue with the time already used and the flipped side.
  const [saved] = useState(() => { const old = readSession(session); return isSame(old, card) ? old : {}; });
  const clock = useRef({ total: saved.total || 0, start: null });
  const drag = useRef(null);
  const locked = useRef(false);
  const [elapsed, setElapsed] = useState(saved.elapsed ?? null);
  const [offset, setOffset] = useState(0);
  const [leaving, setLeaving] = useState(0);
  const flipped = elapsed !== null;
  const [created, setCreated] = useState(null);
  const example = created || card;
  const pairs = created ? null : card.pairs;
  const [loading, setLoading] = useState(false);
  const [failed, setFailed] = useState(false);

  async function createLine() {
    setLoading(true);
    setFailed(false);
    try {
      const saved = await request('/review/' + card.id + '/example', { method: 'POST' });
      setCreated(saved);
      patch('/review', data => ({ ...data, words: data.words.map(w => w.id === card.id ? { ...w, line_de: saved.line_de, line_en: saved.line_en } : w) }));
    } catch { setFailed(true); }
    finally { setLoading(false); }
  }

  useLayoutEffect(() => {
    if (flipped || loading) return;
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
    function keep() { stop(); saveSession(card, { total: timer.total }, session); }
    sync();
    window.addEventListener('pagehide', keep);
    document.addEventListener('visibilitychange', sync);
    window.addEventListener('scroll', sync, { passive: true });
    window.addEventListener('resize', sync);
    return () => {
      stop();
      window.removeEventListener('pagehide', keep);
      document.removeEventListener('visibilitychange', sync);
      window.removeEventListener('scroll', sync);
      window.removeEventListener('resize', sync);
    };
  }, [flipped, loading]);

  function advance(direction = 0) {
    if (busy || locked.current) return;
    if (!flipped) {
      const { total, start } = clock.current;
      const time = Math.round(total + (start === null ? 0 : performance.now() - start));
      setElapsed(time);
      onFlip?.();
      saveSession(card, { elapsed: time }, session);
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
  function release(e, text) {
    if (drag.current?.id !== e.pointerId) return;
    const distance = e.clientX - drag.current.x;
    drag.current = null;
    setOffset(0);
    if (Math.abs(distance) >= 55) advance(Math.sign(distance));
    else if (Math.abs(distance) < 9) text ? speak(text) : advance();
  }
  const cancel = () => { drag.current = null; setOffset(0); };
  // Tapping German text plays it; swiping across it still moves the card.
  function spoken(text, content = text) {
    return <button className="spoken" lang="de" aria-label={'Listen: ' + text}
      onPointerDown={down} onPointerMove={move} onPointerUp={e => release(e, text)} onPointerCancel={cancel}
      onClick={e => { if (!e.detail) speak(text); }}>{content}</button>;
  }
  const shift = leaving ? leaving * (window.innerWidth + 300) : offset;
  return <section className="swipe-area">
    <div className="pile" ref={panel}>
      <NextCard card={next} due={nextDue} learned={learned} unit={unit} last={last}
        label={label} reverse={reverse} canCreate={canCreate}/>
      <article className={'prompt' + (flipped ? ' revealed' : '') + (offset ? ' moving' : '')}
        style={{ transform: 'translateX(' + shift + 'px) rotate(' + shift / 22 + 'deg)' }}>
        <div className="meta"><span>{label || (card.due ? 'Review' : 'New word')}</span>
          <span>{flipped ? (elapsed / 1000).toFixed(1) + ' s' : due + unit}</span></div>
        <div className="question" aria-live="polite">
          {audioError && <small role="alert">Audio unavailable. Try again.</small>}
          <h2>{reverse && !flipped ? <span className="spoken" lang="en">{card.en}</span> : spoken(card.de)}</h2>
          {flipped && <p>{card.en}</p>}
          {(flipped || !reverse) && <div className={'example' + (example.line_de?.length > 160 ? ' long' : '')}>
            {example.line_de ? <>
              <span>{spoken(example.line_de, flipped ? colored(example.line_de, pairs, 'de') : undefined)}</span>
              {flipped && <small lang="en">{colored(example.line_en, pairs, 'en')}</small>}
            </> : canCreate && <>
              <button className="create-line" onClick={createLine} disabled={loading || creating}>
                {loading || creating ? 'Creating line…' : 'Create line'}
              </button>
              {failed && <small role="alert">Line unavailable. Try again later.</small>}
            </>}
          </div>}
        </div>
        <Steps stage={card.stage} learned={learned}/>
        <button className="card-surface" aria-label={flipped ? 'Swipe left for missed or right for correct' : 'Flip card'} disabled={busy}
          onPointerDown={down} onPointerMove={move} onPointerUp={release}
          onPointerCancel={cancel}
          onClick={e => { if (!e.detail) advance(); }}
          onKeyDown={e => { if (['ArrowLeft', 'ArrowRight'].includes(e.key) && !e.repeat) { e.preventDefault(); advance(e.key === 'ArrowLeft' ? -1 : 1); } }}/>
        {flipped && Math.abs(offset) > 40 && <strong className={'stamp ' + (offset < 0 ? 'miss' : '')}>{offset < 0 ? '✕' : '✓'}</strong>}
      </article>
    </div>
    <div className="gesture" aria-live="polite">{busy ? 'Saving review…' : flipped ?
      <><span>✕ Swipe left · Missed</span><span>Correct · Swipe right ✓</span></> : reverse ? 'Tap the card to see the German' : 'Tap the card to flip, tap the German to listen'}</div>
  </section>;
}
