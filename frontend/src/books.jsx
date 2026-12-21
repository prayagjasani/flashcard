import React, { useEffect, useRef, useState } from 'react';
import SwipeCard from './SwipeCard';
import { audioSource, preloadAudio } from './audio';
import { request } from './library';
import { clearSession } from './session';
import { Icon, Modal } from './ui';
import './review.css';
import './books.css';

const SESSION = 'book_session';
const json = (method, body) => ({ method, headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(body) });

// The address keeps the open book and page, so a refresh returns to them.
function readPlace() {
  const match = location.hash.match(/^#(\d+)\/(\d+)$/);
  return match && { book: Number(match[1]), page: Number(match[2]) };
}

function useSpeaker() {
  const player = useRef(null);
  const [failed, setFailed] = useState(false);
  useEffect(() => () => player.current?.pause(), []);
  function stop() { player.current?.pause(); setFailed(false); }
  function speak(text) {
    stop();
    const current = player.current = new Audio(audioSource(text));
    current.play().catch(() => { if (player.current === current) setFailed(true); });
  }
  return { speak, stop, failed };
}

function Shelf({ onOpen }) {
  const [books, setBooks] = useState(null);
  const [error, setError] = useState('');
  const [uploading, setUploading] = useState(false);
  const [removing, setRemoving] = useState(null);
  const [busy, setBusy] = useState(false);
  const input = useRef(null);

  function load() {
    setError('');
    request('/api/books').then(setBooks).catch(e => setError(e.message));
  }
  useEffect(load, []);

  async function add(event) {
    const file = event.target.files[0];
    event.target.value = '';
    if (!file) return;
    setError('');
    if (file.size > 50 * 1024 * 1024) return setError('The PDF is larger than 50 MB.');
    setUploading(true);
    try {
      const form = new FormData();
      form.append('name', file.name.replace(/\.pdf$/i, '').replace(/[_]+/g, ' ').trim() || 'Book');
      form.append('file', file);
      onOpen(await request('/api/books', { method: 'POST', body: form }));
    } catch (e) { setError(e.message); setUploading(false); }
  }
  async function remove() {
    setBusy(true);
    try {
      await request('/api/books/' + removing.id, { method: 'DELETE' });
      setBooks(old => old.filter(book => book.id !== removing.id));
    } catch (e) { setError(e.message); }
    finally { setBusy(false); setRemoving(null); }
  }
  return <>
    <header><h1>Books</h1></header>
    <input ref={input} type="file" accept="application/pdf,.pdf" aria-label="Choose a PDF book" hidden onChange={add}/>
    <button className="primary add-book" disabled={uploading} onClick={() => input.current.click()}><Icon name="plus"/>{uploading ? 'Adding your book…' : 'Add book'}</button>
    {error && <p role="alert">{error} {!books && <button className="secondary" onClick={load}>Reload</button>}</p>}
    {!books ? !error && <p role="status">Loading your books…</p> : !books.length ?
      <p className="empty">Add a German PDF. You learn the words of each page first, then read it.</p> :
      <ul className="shelf">{books.map(book => <li key={book.id}>
        <button className="book-open" onClick={() => onOpen(book)}><Icon name="book"/>
          <span><strong>{book.name}</strong><small>Page {book.page} of {book.pages}</small></span></button>
        <button className="book-remove" aria-label={'Delete ' + book.name} onClick={() => setRemoving(book)}><Icon name="trash"/></button>
      </li>)}</ul>}
    {removing && <Modal title={'Delete ' + removing.name + '?'} busy={busy} onClose={() => setRemoving(null)}>
      <p>This cannot be undone. The words you already studied stay in your library.</p>
      <div className="dialog-actions"><button className="secondary" disabled={busy} onClick={() => setRemoving(null)}>Cancel</button>
        <button className="danger" disabled={busy} onClick={remove}>{busy ? 'Deleting…' : 'Delete book'}</button></div>
    </Modal>}
  </>;
}

function Vocabulary({ page, onDone }) {
  const line = word => ({ ...word, stage: 0, due: 0, line_de: page.sentences[word.sentence].de, line_en: page.sentences[word.sentence].en });
  const total = page.words.length;
  // Missed words go to the end and come back until each was right once.
  const [queue, setQueue] = useState(() => page.words.filter(word => !word.done).map(line));
  const [round, setRound] = useState(0);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState('');
  const { speak, stop, failed } = useSpeaker();
  const [card, next] = queue;

  useEffect(() => {
    preloadAudio([card, next].flatMap(word => word ? [word.de, word.line_de] : []));
  }, [card?.id, next?.id]);

  async function grade(elapsed_ms, missed) {
    setBusy(true);
    setError('');
    try {
      await Promise.all([request('/api/book-words/' + card.id, json('POST', { missed, elapsed_ms })),
        new Promise(resolve => setTimeout(resolve, 240))]);
      clearSession(SESSION);
      stop();
      const rest = queue.slice(1);
      if (missed) rest.push(card);
      if (!rest.length) return onDone();
      setQueue(rest);
    } catch (e) { setError(e.message); }
    finally { setBusy(false); setRound(value => value + 1); }
  }
  const known = total - queue.length;
  return <section aria-label="Page vocabulary">
    <p className="lead">Learn these words, then read the page.</p>
    <div className="page-progress" role="progressbar" aria-label="Words learned on this page" aria-valuemin="0" aria-valuemax={total} aria-valuenow={known}>
      <i style={{ width: known / total * 100 + '%' }}/></div>
    <p className="page-count">{known} of {total} words</p>
    {error && <p role="alert">{error} Swipe again to retry.</p>}
    <SwipeCard key={card.id + '-' + round} card={card} next={next} due={queue.length} nextDue={queue.length - 1}
      learned={0} unit=" left" last="Now you can read!" session={SESSION} busy={busy} onSave={grade} speak={speak} audioError={failed}/>
  </section>;
}

function Reader({ page }) {
  const [picked, setPicked] = useState(null);
  const [original, setOriginal] = useState(false);
  const { speak, failed } = useSpeaker();
  const meanings = new Map();
  for (const word of page.words)
    for (const form of [word.form, word.de.replace(/^(der|die|das|sich) /, '')]) meanings.set(form.toLowerCase(), word);
  const paragraphs = [];
  page.sentences.forEach((sentence, i) => (paragraphs[sentence.paragraph] ||= []).push({ ...sentence, i }));

  function pick(text, sentence) {
    setPicked({ text, sentence, word: meanings.get(text.toLowerCase()) });
    speak(text);
  }
  return <section aria-label="Read the page">
    <div className="lists sections">{['Text', 'Original page'].map((label, i) =>
      <button key={label} aria-pressed={original === !!i} onClick={() => setOriginal(!!i)}>{label}</button>)}</div>
    {original ? <img className="page-picture" src={'/api/books/' + page.book.id + '/pages/' + page.number + '/image'} alt={'Page ' + page.number}/> :
      !page.sentences.length ? <p className="empty">There is no text on this page.</p> :
      <article className="page-text" lang="de">{paragraphs.filter(Boolean).map((sentences, p) => <p key={p}>{sentences.map(sentence =>
        <span key={sentence.i} className={picked?.sentence.i === sentence.i ? 'picked' : ''}>
          {sentence.de.split(/([\p{L}]+(?:[-’'][\p{L}]+)*)/u).map((part, i) => i % 2 ?
            <span key={i} role="button" tabIndex="0" className={'word' + (picked?.sentence.i === sentence.i && picked.text === part ? ' current' : '')}
              onClick={() => pick(part, sentence)} onKeyDown={e => { if (['Enter', ' '].includes(e.key)) { e.preventDefault(); pick(part, sentence); } }}>{part}</span> : part)}{' '}
        </span>)}</p>)}</article>}
    {!original && picked && <aside className="meaning" aria-live="polite">
      <button className="meaning-close" aria-label="Close translation" onClick={() => setPicked(null)}>×</button>
      <h2><span lang="de">{picked.word?.de || picked.text}</span>{picked.word && <> · {picked.word.en}</>}</h2>
      {picked.sentence.en && <p>{picked.sentence.en}</p>}
      {failed && <small role="alert">Audio unavailable. Try again.</small>}
      <button className="secondary" onClick={() => speak(picked.sentence.de)}>Listen to the sentence</button>
    </aside>}
    {!original && !picked && page.sentences.length > 0 && <p className="page-count">Tap a word to hear it and see what it means.</p>}
  </section>;
}

function Book({ place, onMove, onClose }) {
  const [page, setPage] = useState(null);
  const [error, setError] = useState('');
  const [wanted, setWanted] = useState(String(place.page));
  const revision = useRef(0);
  const timer = useRef(null);
  const path = '/api/books/' + place.book + '/pages/' + place.page;

  async function load() {
    const id = ++revision.current;
    clearTimeout(timer.current);
    setError('');
    try {
      let result = await request(path);
      if (result.status === 'missing') {
        await request(path + '/prepare', { method: 'POST' });
        result = { ...result, status: 'working' };
      }
      if (id !== revision.current) return;
      setPage(result);
      if (result.status === 'working') timer.current = setTimeout(load, 2000);
      // Prepare the following page while this one is being studied.
      if (result.status === 'ready' && place.page < result.book.pages)
        request('/api/books/' + place.book + '/pages/' + (place.page + 1) + '/prepare', { method: 'POST' }).catch(() => {});
    } catch (e) { if (id === revision.current) setError(e.message); }
  }
  useEffect(() => {
    setPage(null);
    setWanted(String(place.page));
    load();
    request('/api/books/' + place.book + '/position', json('POST', { page: place.page })).catch(() => {});
    window.scrollTo(0, 0);
    return () => { ++revision.current; clearTimeout(timer.current); };
  }, [path]);

  function retry() {
    setPage(old => old && { ...old, status: 'working' });
    request(path + '/prepare', { method: 'POST' }).then(load).catch(e => setError(e.message));
  }
  function go(number) { if (page && number >= 1 && number <= page.book.pages && number !== place.page) onMove({ ...place, page: number }); }
  const count = page?.book.pages;
  return <>
    <header className="book-header"><button className="secondary" aria-label="All books" onClick={onClose}><Icon name="back"/></button>
      <h1>{page?.book.name || 'Book'}</h1></header>
    <form className="page-picker" onSubmit={e => { e.preventDefault(); go(Number(wanted)); }}>
      <button type="button" className="secondary" aria-label="Previous page" disabled={!count || place.page <= 1} onClick={() => go(place.page - 1)}><Icon name="back"/></button>
      <label>Page <input inputMode="numeric" aria-label="Page number" value={wanted} onChange={e => setWanted(e.target.value.replace(/\D/g, ''))}
        onBlur={() => { const number = Number(wanted); number >= 1 && number <= count ? go(number) : setWanted(String(place.page)); }}/> {count && 'of ' + count}</label>
      <button type="button" className="secondary" aria-label="Next page" disabled={!count || place.page >= count} onClick={() => go(place.page + 1)}><Icon name="next"/></button>
    </form>
    {error ? <p role="alert">{error} <button className="secondary" onClick={load}>Reload</button></p> :
      !page ? <p role="status">Opening the page…</p> :
      page.status === 'working' ? <div className="preparing" role="status"><Icon name="book"/><h2>Preparing page {place.page}…</h2><p>Finding the words you need. This can take a minute.</p></div> :
      page.status === 'failed' ? <p role="alert">{page.error}. <button className="secondary" onClick={retry}>Try again</button></p> :
      page.opened ? <><Reader key={path} page={page}/>{place.page < count && <button className="primary next-page" onClick={() => go(place.page + 1)}>Next page</button>}</> :
      <Vocabulary key={path} page={page} onDone={load}/>}
  </>;
}

export default function Books() {
  const [place, setPlace] = useState(readPlace);
  useEffect(() => {
    const changed = () => setPlace(readPlace());
    window.addEventListener('hashchange', changed);
    return () => window.removeEventListener('hashchange', changed);
  }, []);
  return <main id="ui-main" className="review books">
    {place ? <Book place={place} onMove={to => { location.hash = to.book + '/' + to.page; }} onClose={() => { location.hash = ''; }}/> :
      <Shelf onOpen={book => { location.hash = book.id + '/' + book.page; }}/>}
  </main>;
}
