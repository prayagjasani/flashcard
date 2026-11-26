import React, { useEffect, useState, lazy, Suspense } from 'react';
import { createRoot } from 'react-dom/client';
import { deckFolder, descendants, folderUrl, normalizeLibrary, orderedFolders, request } from './library';
import './styles.css';
import '../../static/css/app-theme.css';
import '../../static/js/app-shell.js';

import { Icon } from './ui';
let dialogsPromise;
const loadDialogs = () => {
  if (!dialogsPromise) dialogsPromise = import('./dialogs').catch(error => { dialogsPromise = null; throw error; });
  return dialogsPromise;
};
const FolderForm = lazy(() => loadDialogs().then(module => ({ default: module.FolderForm })));
const StudyPicker = lazy(() => loadDialogs().then(module => ({ default: module.StudyPicker })));
const Focus = lazy(() => import('./focus'));
const Streaks = lazy(() => import('./streaks'));

function App() {
  const [path, setPath] = useState(() => location.pathname);
  const [folderName, setFolderName] = useState(() => new URLSearchParams(location.search).get('name') || '');
  // Library and folder screens switch instantly in-page instead of reloading the app.
  useEffect(() => {
    const sync = () => { setPath(location.pathname); setFolderName(new URLSearchParams(location.search).get('name') || ''); setQuery(''); };
    const onClick = event => {
      if (event.defaultPrevented || event.button !== 0 || event.metaKey || event.ctrlKey || event.shiftKey || event.altKey) return;
      const link = event.target.closest?.('a[href]');
      if (!link || (link.target && link.target !== '_self') || link.hasAttribute('download')) return;
      const url = new URL(link.href, location.href);
      if (url.origin !== location.origin) return;
      const params = url.searchParams;
      const inApp = (url.pathname === '/' && !params.has('mode') && !params.has('deck'))
        || (url.pathname === '/folder' && !params.has('legacy'))
        || url.pathname === '/streaks' || url.pathname === '/focus';
      if (!inApp) return;
      event.preventDefault();
      if (url.pathname + url.search !== location.pathname + location.search) history.pushState(null, '', url.pathname + url.search);
      sync();
      window.scrollTo(0, 0);
    };
    document.addEventListener('click', onClick);
    window.addEventListener('popstate', sync);
    return () => { document.removeEventListener('click', onClick); window.removeEventListener('popstate', sync); };
  }, []);
  useEffect(() => { document.title = path === '/focus' ? 'Flashcards · Focus' : path === '/streaks' ? 'Flashcards · Streaks' : folderName ? `Flashcards · ${folderName}` : 'Flashcards · Your library'; }, [folderName, path]);
  const [library, setLibrary] = useState(() => {
    try {
      const cached = localStorage.getItem('flashcard_home_cache_v1') || localStorage.getItem('home_data_cache');
      return cached ? normalizeLibrary(JSON.parse(cached)) : null;
    } catch { return null; }
  });
  useEffect(() => {
    const connection = navigator.connection;
    if (!library || connection?.saveData || /(^|-)2g$/.test(connection?.effectiveType || '')) return;
    let idle;
    const timer = setTimeout(() => {
      const warm = () => {
        if (navigator.onLine) loadDialogs().catch(() => {});
      };
      if ('requestIdleCallback' in window) idle = window.requestIdleCallback(warm, { timeout: 500 });
      else warm();
    }, 0);
    return () => {
      clearTimeout(timer);
      if (idle !== undefined) window.cancelIdleCallback(idle);
    };
  }, [Boolean(library)]);
  const [error, setError] = useState('');
  const [loading, setLoading] = useState(() => !library);
  const [query, setQuery] = useState('');
  const [action, setAction] = useState(null);
  const [study, setStudy] = useState(null);
  const [notice, setNotice] = useState('');
  const [reordering, setReordering] = useState(false);
  async function refresh(isBackground = false) {
    if (!isBackground) setLoading(true);
    setError('');
    try {
      const data = await request('/home-data');
      if (data) {
        try {
          localStorage.setItem('flashcard_home_cache_v1', JSON.stringify(data));
          localStorage.setItem('home_data_cache', JSON.stringify(data));
        } catch (e) {}
      }
      setLibrary(normalizeLibrary(data));
    }
    catch (err) { if (!library) setError(err.message); }
    finally { setLoading(false); }
  }
  useEffect(() => { refresh(Boolean(library)); }, []);
  const folders = orderedFolders(library?.folders || [], library?.folder_order);
  const decks = library?.decks || [];
  const current = folders.find(f => f.name === folderName);
  const search = query.trim().toLowerCase();
  const scopedNames = folderName ? descendants(folderName, folders) : null;
  const visibleFolders = folders.filter(f => search
    ? f.name.toLowerCase().includes(search) && (!scopedNames || (scopedNames.has(f.name) && f.name !== folderName))
    : (f.parent || '') === folderName);
  const visibleDecks = decks.filter(d => search
    ? d.name.toLowerCase().includes(search) && (!scopedNames || scopedNames.has(deckFolder(d)))
    : folderName && deckFolder(d) === folderName);
  async function reorder(folder, offset) {
    const siblings = folders.filter(f => (f.parent || '') === folderName);
    const neighbor = siblings[siblings.findIndex(f => f.name === folder.name) + offset];
    if (!neighbor) return;
    const order = folders.map(f => f.name);
    const a = order.indexOf(folder.name), b = order.indexOf(neighbor.name);
    [order[a], order[b]] = [order[b], order[a]];
    const previousOrder = library.folder_order;
    // Move it on screen immediately; undo only if the server rejects it.
    setLibrary(prev => ({ ...prev, folder_order: order }));
    setReordering(true); setError('');
    try {
      await request('/order/folders', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ order }) });
      setNotice('Folder order updated.');
    } catch (err) { setLibrary(prev => ({ ...prev, folder_order: previousOrder })); setError(err.message); }
    finally { setReordering(false); }
  }
  const studyDecks = scopedNames ? decks.filter(d => scopedNames.has(deckFolder(d))) : decks;
  if (path === '/focus') return <Suspense fallback={<p className="empty" role="status">Opening focus…</p>}><Focus /></Suspense>;
  if (path === '/streaks') return <><study-navigation key="streaks" page="streaks" /><Suspense fallback={<p className="empty" role="status">Opening your streaks…</p>}><Streaks /></Suspense></>;
  const closeMenu = event => { event.currentTarget.closest('details').open = false; };
  return <><study-navigation key="library" page="library" /><div className="app-shell">
    <main id="ui-main" tabIndex="-1">
      <div className="page-topbar"><details className="create-menu"><summary aria-label="Create">{<Icon name="plus" />}</summary><div className="menu-panel"><a href="/create" onClick={closeMenu}><Icon name="cards" />New deck</a><button onClick={e => { closeMenu(e); setAction({ type: 'create', parent: folderName }); }} disabled={!library}><Icon />New folder</button></div></details></div>
      {folderName && <nav className="breadcrumb" aria-label="Breadcrumb"><a href="/">Library</a><span>/</span>{current?.parent && <><a href={folderUrl(current.parent)}>{current.parent}</a><span>/</span></>}<span aria-current="page">{folderName}</span></nav>}
      {folderName && <h1 className="folder-page-title">{folderName}</h1>}
      <section className="library" aria-labelledby="library-title"><div className="section-header"><h2 id="library-title">{folderName ? 'In this folder' : 'Your library'}{library && <span className="count">{folderName ? studyDecks.length : decks.length} decks</span>}</h2></div>
        {folderName && <a className="text-button" href={`${folderUrl(folderName)}&legacy=1`}>Manage decks</a>}
        <label className="search"><Icon name="search" /><input type="search" aria-label="Search folders and decks" placeholder="Search folders and decks…" value={query} onChange={e => setQuery(e.target.value)} /></label>
        {notice && <p className="notice" role="status">{notice}</p>}
        {error && <div className="error" role="alert"><span>{error}</span><button onClick={() => refresh()} disabled={loading}>Try again</button></div>}
        {loading && <p className="empty" role="status">Loading your library…</p>}
        {!loading && library && folderName && !current && <p className="empty">This folder no longer exists. <a href="/">Back to your library</a></p>}
        {library && <div className="folder-grid">{visibleFolders.map((folder, index) => {
          const nested = descendants(folder.name, folders);
          const count = decks.filter(d => nested.has(deckFolder(d))).length;
          const children = folders.filter(f => f.parent === folder.name).length;
          return <article className="folder-card" key={folder.name}><a className="folder-link" href={folderUrl(folder.name)}><span className="folder-icon"><Icon /></span><span><strong>{folder.name}</strong><small>{children > 0 && `${children} subfolder${children === 1 ? '' : 's'} · `}{count} deck{count === 1 ? '' : 's'}</small></span></a>
            {folder.name !== 'Uncategorized' && <details className="folder-menu"><summary aria-label={`Manage ${folder.name}`}>⋮</summary><div className="menu-panel">{['rename', 'move', 'delete'].map(type => <button key={type} onClick={e => { e.currentTarget.closest('details').open = false; setAction({ type, folder }); }}>{type[0].toUpperCase() + type.slice(1)}</button>)}{!search && <><button disabled={reordering || index === 0} onClick={() => reorder(folder, -1)}>Move up</button><button disabled={reordering || index === visibleFolders.length - 1} onClick={() => reorder(folder, 1)}>Move down</button></>}</div></details>}
          </article>;
        })}</div>}
        {visibleDecks.length > 0 && <><h3 className="list-label">Decks</h3><div className="folder-grid">{visibleDecks.map(deck => <button className="deck-row" key={deck.name} onClick={() => setStudy(deck.name)}><span className="folder-icon"><Icon name="cards" /></span><span><strong>{deck.name}</strong><small>{deckFolder(deck)}</small></span><Icon name="arrow" /></button>)}</div></>}
        {!loading && library && !visibleFolders.length && !visibleDecks.length && !error && <div className="empty"><Icon name="cards" width="32" height="32" /><h3>{search ? 'No matches yet' : 'Room for something new'}</h3><p>{search ? 'Try another folder or deck name.' : 'Create a deck to start your next study session.'}</p>{search ? <button className="secondary" onClick={() => setQuery('')}>Clear search</button> : <a className="primary" href="/create">Create your first deck</a>}</div>}
      </section>
    </main>
    <Suspense fallback={null}>
    {action && <FolderForm action={action} folders={folders} onClose={() => setAction(null)} onSaved={() => { setAction(null); setNotice('Folder updated.'); refresh(true); }} />}
    {study !== null && <StudyPicker decks={studyDecks} initialDeck={study} onClose={() => setStudy(null)} />}
    </Suspense>
  </div></>;
}

createRoot(document.getElementById('root')).render(<App />);
if ('serviceWorker' in navigator && import.meta.env.PROD) {
  window.addEventListener('load', () => navigator.serviceWorker.register('/static/sw.js', { updateViaCache: 'none' }).catch(() => {}));
}
