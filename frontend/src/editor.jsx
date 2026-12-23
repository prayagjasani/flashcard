import React, { useEffect, useMemo, useRef, useState } from 'react';
import { useSpeaker } from './audio';
import { deckKey, deckLink, deckTitle, post, readCards, toCsv } from './library';
import { askBeforeLeaving, navigate } from './router';
import { CARDS, change, load as loadData, peek, put } from './store';
import { Header } from './practice';
import { Icon, Modal } from './ui';
import './review.css';
import './practice.css';
import './editor.css';

const PAGE = 60;
const count = number => number + (number === 1 ? ' card' : ' cards');

// Pasted text with a live check, shared by new decks and "Paste a list".
function CardText({ text, onText, germanFirst, onGermanFirst, autoFocus }) {
  const { cards, problems } = useMemo(() => readCards(text, germanFirst), [text, germanFirst]);
  return <>
    <label className="field">Cards
      <textarea rows="8" autoFocus={autoFocus} value={text} onChange={e => onText(e.target.value)} spellCheck="false"
        placeholder={germanFirst ? 'sprechen, to speak\ngeben, to give' : 'to speak, sprechen\nto give, geben'}/></label>
    <p className="hint left">One card per line: {germanFirst ? 'German, then English' : 'English, then German'}, separated by a comma, semicolon or tab. You can paste two columns from a spreadsheet.</p>
    <label className="toggle"><input type="checkbox" checked={germanFirst} onChange={e => onGermanFirst(e.target.checked)}/>German comes first</label>
    {text.trim() && <div className="paste-check" role="status">
      <strong>{count(cards.length)} ready</strong>
      {cards.length > 0 && <p><span lang="de">{cards[0].de}</span> = {cards[0].en}</p>}
      {problems.length > 0 && <p className="problem">Check {problems.length === 1 ? 'line' : 'lines'} {problems.slice(0, 5).map(item => item.number).join(', ')}{problems.length > 5 ? '…' : ''}: each line needs exactly one English and one German text. Put a text that contains a comma in "quotes".</p>}
    </div>}
  </>;
}

export function CreateDeck() {
  const [name, setName] = useState('');
  const [text, setText] = useState('');
  const [germanFirst, setGermanFirst] = useState(false);
  const [error, setError] = useState('');
  const [busy, setBusy] = useState(false);
  const { cards, problems } = useMemo(() => readCards(text, germanFirst), [text, germanFirst]);
  const dirty = useRef(false);
  dirty.current = !!text.trim() && !busy;
  useEffect(() => {
    const warn = e => { if (dirty.current) e.preventDefault(); };
    window.addEventListener('beforeunload', warn);
    const stop = askBeforeLeaving(() => dirty.current);
    return () => { stop(); window.removeEventListener('beforeunload', warn); };
  }, []);

  async function submit(e) {
    e.preventDefault();
    const key = deckKey(name);
    if (!/[a-zA-Z0-9]/.test(key)) return setError('Give your deck a name with letters or numbers.');
    if (!cards.length) return setError('Add at least one card.');
    if (problems.length) return setError('Fix the marked lines first, so no card gets lost.');
    setBusy(true);
    setError('');
    try {
      await change(() => post('/deck/create', { name: key, data: toCsv(cards) }), ...CARDS);
      dirty.current = false;
      navigate('/library#decks');
    } catch (e) { setError(e.message); setBusy(false); }
  }
  return <main id="ui-main" className="review practice">
    <Header title="New deck"/>
    <form className="panel deck-form" onSubmit={submit}>
      <label className="field">Deck name<input autoFocus maxLength={50} value={name} onChange={e => setName(e.target.value)} placeholder="Food and drink"/></label>
      <CardText text={text} onText={setText} germanFirst={germanFirst} onGermanFirst={setGermanFirst}/>
      {error && <p className="error" role="alert">{error}</p>}
      <button className="primary" disabled={busy}>{busy ? 'Creating…' : 'Create deck'}</button>
    </form>
  </main>;
}

function CardDialog({ card, onClose, onSave, busy, error }) {
  const [de, setDe] = useState(card?.de || '');
  const [en, setEn] = useState(card?.en || '');
  return <Modal title={card ? 'Edit card' : 'Add card'} onClose={onClose} busy={busy}>
    <form onSubmit={e => { e.preventDefault(); if (de.trim() && en.trim()) onSave({ de: de.trim(), en: en.trim() }); }}>
      <label className="field">German<input autoFocus lang="de" value={de} onChange={e => setDe(e.target.value)} disabled={busy}/></label>
      <label className="field">English<input value={en} onChange={e => setEn(e.target.value)} disabled={busy}/></label>
      {error && <p className="error" role="alert">{error}</p>}
      <div className="dialog-actions"><button type="button" className="secondary" onClick={onClose} disabled={busy}>Cancel</button>
        <button className="primary" disabled={busy || !de.trim() || !en.trim()}>{busy ? 'Saving…' : 'Save'}</button></div>
    </form>
  </Modal>;
}

function PasteDialog({ onClose, onSave, busy, error }) {
  const [text, setText] = useState('');
  const [germanFirst, setGermanFirst] = useState(false);
  const { cards, problems } = readCards(text, germanFirst);
  return <Modal title="Paste a list" onClose={onClose} busy={busy}>
    <CardText text={text} onText={setText} germanFirst={germanFirst} onGermanFirst={setGermanFirst} autoFocus/>
    {error && <p className="error" role="alert">{error}</p>}
    <div className="dialog-actions"><button className="secondary" onClick={onClose} disabled={busy}>Cancel</button>
      <button className="primary" disabled={busy || !cards.length || problems.length > 0} onClick={() => onSave(cards)}>{busy ? 'Saving…' : 'Add ' + count(cards.length)}</button></div>
  </Modal>;
}

function RenameDialog({ deck, onClose, onDone }) {
  const [name, setName] = useState(deckTitle(deck));
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState('');
  async function submit(e) {
    e.preventDefault();
    const key = deckKey(name);
    if (!/[a-zA-Z0-9]/.test(key)) return setError('Use a name with letters or numbers.');
    if (key === deck) return onClose();
    setBusy(true);
    try { await change(() => post('/deck/rename', { old_name: deck, new_name: key }), ...CARDS); onDone(key); }
    catch (e) { setError(e.message); setBusy(false); }
  }
  return <Modal title="Rename deck" onClose={onClose} busy={busy}><form onSubmit={submit}>
    <label className="field">Deck name<input autoFocus maxLength={50} value={name} onChange={e => { setName(e.target.value); setError(''); }} disabled={busy}/></label>
    {error && <p className="error" role="alert">{error}</p>}
    <div className="dialog-actions"><button type="button" className="secondary" onClick={onClose} disabled={busy}>Cancel</button><button className="primary" disabled={busy}>{busy ? 'Saving…' : 'Rename'}</button></div>
  </form></Modal>;
}

function DeleteDialog({ deck, total, onClose }) {
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState('');
  async function remove() {
    setBusy(true);
    try { await change(() => post('/deck/delete', { name: deck }, 'DELETE'), ...CARDS); navigate('/library#decks', { replace: true }); }
    catch (e) { setError(e.message); setBusy(false); }
  }
  return <Modal title={'Delete ' + deckTitle(deck) + '?'} onClose={onClose} busy={busy}>
    <p>The deck and its {count(total)} will be deleted. This cannot be undone.</p>
    {error && <p className="error" role="alert">{error}</p>}
    <div className="dialog-actions"><button className="secondary" onClick={onClose} disabled={busy}>Keep it</button><button className="danger" onClick={remove} disabled={busy}>{busy ? 'Deleting…' : 'Delete deck'}</button></div>
  </Modal>;
}

export function EditDeck({ deck: initial }) {
  const [deck, setDeck] = useState(initial);
  const [cards, setCards] = useState(() => peek(deckLink('/cards', initial)) || null);
  const touched = useRef(false);
  const [error, setError] = useState('');
  const [saveError, setSaveError] = useState('');
  const [busy, setBusy] = useState(false);
  const [open, setOpen] = useState(null);
  const [removed, setRemoved] = useState(null);
  const [query, setQuery] = useState('');
  const [limit, setLimit] = useState(PAGE);
  const { speak, failed } = useSpeaker();

  function load(quiet) {
    if (!quiet) setCards(null);
    setError('');
    setSaveError('');
    setRemoved(null);
    // Once something was opened or changed, the list stays as it is. The server
    // refuses to save over cards that this list does not show.
    loadData(deckLink('/cards', deck), { force: true }).then(result => { if (!quiet || !touched.current) setCards(result); })
      .catch(e => { if (!quiet || !touched.current) setError(e.message); });
  }
  useEffect(() => { if (initial) load(!!cards); }, []);

  // The list on screen only changes after the server has saved it.
  async function save(next, undo = null) {
    if (busy) return;
    touched.current = true;
    setBusy(true);
    setSaveError('');
    try {
      await change(() => post('/deck/update', { name: deck, content: toCsv(next), previous: toCsv(cards) }), ...CARDS);
      put(deckLink('/cards', deck), next);
      setCards(next);
      setOpen(null);
      setRemoved(undo);
    } catch (e) { setSaveError(e.message); }
    finally { setBusy(false); }
  }
  function show(what) { touched.current = true; setSaveError(''); setOpen(what); }
  function restore() {
    const next = [...cards];
    next.splice(removed.index, 0, removed.card);
    save(next);
  }
  function download() {
    const url = URL.createObjectURL(new Blob(['\ufeff' + toCsv(cards)], { type: 'text/csv' }));
    Object.assign(document.createElement('a'), { href: url, download: deck + '.csv' }).click();
    setTimeout(() => URL.revokeObjectURL(url), 1000);
  }
  if (!initial) return <main id="ui-main" className="review practice"><Header title="Edit deck"/><p className="empty">Choose a deck in your <a href="/library#decks">Library</a> to edit it.</p></main>;
  const text = query.trim().toLowerCase();
  const found = (cards || []).map((card, index) => ({ card, index })).filter(({ card }) => (card.de + ' ' + card.en).toLowerCase().includes(text));
  return <main id="ui-main" className="review practice">
    <Header title={deckTitle(deck)}/>
    {error ? <p role="alert">{error} <button className="secondary" onClick={() => load()}>Reload</button></p> : !cards ? <p role="status">Loading your cards…</p> : <>
      <div className="practice-tools top"><button className="primary" onClick={() => show('add')}><Icon name="plus"/>Add card</button>
        <button className="secondary" onClick={() => show('paste')}><Icon name="paste"/>Paste a list</button></div>
      {saveError && !open && <p className="error" role="alert">{saveError} <button className="secondary" onClick={() => load()}>Reload deck</button></p>}
      {failed && <p role="alert">Audio unavailable. Try again.</p>}
      {cards.length > 8 && <label className="search"><Icon name="search"/><input type="search" aria-label="Find a card" placeholder="Find a card" value={query} onChange={e => { setQuery(e.target.value); setLimit(PAGE); }}/></label>}
      <p className="hint left">{text ? found.length + ' of ' + count(cards.length) : count(cards.length)}</p>
      {!cards.length && <p className="empty">This deck is empty. Add your first card.</p>}
      <ul className="card-rows">{found.slice(0, limit).map(({ card, index }) => <li key={index + card.de}>
        <button className="heard" onClick={() => speak(card.de)}><Icon name="sound"/><span><strong lang="de">{card.de}</strong><small>{card.en}</small></span></button>
        <button className="row-action" aria-label={'Edit ' + card.de} disabled={busy} onClick={() => show({ index })}><Icon name="edit"/></button>
        <button className="row-action delete" aria-label={'Delete ' + card.de} disabled={busy} onClick={() => save(cards.filter((_, i) => i !== index), { card, index })}><Icon name="trash"/></button>
      </li>)}</ul>
      {found.length > limit && <button className="secondary wide" onClick={() => setLimit(limit + PAGE)}>Show more</button>}
      <section className="manage" aria-label="Manage deck"><h2>Manage deck</h2>
        <button className="secondary" onClick={() => show('rename')}><Icon name="edit"/>Rename</button>
        <button className="secondary" onClick={download} disabled={!cards.length}><Icon name="download"/>Save as CSV</button>
        <button className="danger" onClick={() => show('delete')}><Icon name="trash"/>Delete deck</button></section>
      {removed && <div className="undo" role="status"><span>Deleted <strong lang="de">{removed.card.de}</strong></span>
        <button disabled={busy} onClick={restore}>Undo</button><button aria-label="Close message" onClick={() => setRemoved(null)}>×</button></div>}
    </>}
    {open === 'add' && <CardDialog busy={busy} error={saveError} onClose={() => show(null)} onSave={card => save([card, ...cards])}/>}
    {open?.index >= 0 && <CardDialog card={cards[open.index]} busy={busy} error={saveError} onClose={() => show(null)} onSave={card => save(cards.map((old, i) => i === open.index ? card : old))}/>}
    {open === 'paste' && <PasteDialog busy={busy} error={saveError} onClose={() => show(null)} onSave={list => save([...cards, ...list])}/>}
    {open === 'rename' && <RenameDialog deck={deck} onClose={() => show(null)} onDone={name => { setDeck(name); setOpen(null); history.replaceState(history.state, '', deckLink('/edit', name)); }}/>}
    {open === 'delete' && <DeleteDialog deck={deck} total={cards.length} onClose={() => show(null)}/>}
  </main>;
}

export default function Editor({ mode, deck }) {
  return mode === 'create' ? <CreateDeck/> : <EditDeck deck={deck}/>;
}
