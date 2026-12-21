/* This small shared shell is used by React and the original HTML pages. */
(() => {
  // Indeterminate navigation progress shared by React and the HTML pages.
  if (!document.getElementById('navigation-progress')) {
    const progress = document.createElement('div');
    progress.id = 'navigation-progress';
    progress.className = 'ui-navigation-progress';
    progress.setAttribute('role', 'progressbar');
    progress.setAttribute('aria-label', 'Loading page');
    progress.innerHTML = '<span></span>';
    progress.hidden = document.readyState === 'complete';
    document.body.append(progress);
    let timeout, showTimer;
    const finish = () => { progress.hidden = true; clearTimeout(timeout); clearTimeout(showTimer); };
    const start = () => {
      // Only show the bar if the page is genuinely slow, so fast clicks feel instant.
      clearTimeout(showTimer);
      showTimer = setTimeout(() => { progress.hidden = false; }, 400);
      clearTimeout(timeout);
      // Recover if the browser cancels a navigation without firing an error.
      timeout = setTimeout(finish, 30000);
    };
    window.addEventListener('load', finish);
    window.addEventListener('pageshow', finish);
    if (window.navigation) {
      window.navigation.addEventListener('navigate', event => {
        if (!event.hashChange && !event.downloadRequest && !event.defaultPrevented && !event.destination?.sameDocument) start();
      });
      window.navigation.addEventListener('navigateerror', finish);
      window.navigation.addEventListener('navigatesuccess', finish);
    } else {
      document.addEventListener('click', event => {
        const link = event.target.closest?.('a[href]');
        if (!link || event.defaultPrevented || event.button !== 0 || event.ctrlKey || event.metaKey || event.shiftKey || event.altKey || link.hasAttribute('download') || (link.target && link.target !== '_self')) return;
        const destination = new URL(link.href, location.href);
        if (destination.origin === location.origin && (destination.pathname !== location.pathname || destination.search !== location.search)) start();
      });
      window.addEventListener('beforeunload', start);
    }
  }
  // Prerender same-site pages on hover / press so the next screen is already open on click.
  if (window.HTMLScriptElement?.supports?.('speculationrules') && !document.getElementById('app-speculation-rules')) {
    const rules = document.createElement('script');
    rules.type = 'speculationrules';
    rules.id = 'app-speculation-rules';
    rules.textContent = JSON.stringify({
      prerender: [{
        where: { and: [
          { href_matches: '/*' },
          { not: { href_matches: '/static/*' } },
          { not: { selector_matches: '[download], [target=_blank], [data-no-prerender]' } },
        ] },
        eagerness: 'moderate',
      }],
    });
    document.head.append(rules);
  }
  const paths = {
    learn: '<path d="M3 10 12 3l9 7M5 9v12h14V9M9 21v-7h6v7"/>',
    library: '<path d="M4 4h4v16H4zM8 4h4v16H8zM12.6 5.3l3.9-1 4 15.4-3.9 1z"/>',
    books: '<path d="M6 3h13v18H6a2 2 0 0 1-2-2V5a2 2 0 0 1 2-2ZM4 19a2 2 0 0 1 2-2h13M9 7h6"/>',
    create: '<rect x="4" y="4" width="16" height="16" rx="4"/><path d="M12 8v8M8 12h8"/>',
    streaks: '<path d="M12 3c1 3.5 5 5.5 5 10a5 5 0 0 1-10 0c0-2 1-3.5 2-4.5.2 1.7 1 2.8 2 3.2C10.5 8.6 11 5.6 12 3Z"/>',
    pdf: '<path d="M14 3H5v18h14V8l-5-5ZM14 3v5h5M8 12h8M8 16h5"/>',
    video: '<rect x="3" y="4" width="18" height="16" rx="4"/><path d="m10 9 5 3-5 3V9Z"/>',
    story: '<path d="M12 5v16M12 5C9 3 6 3 3 4v15c3-1 6-1 9 2 3-3 6-3 9-2V4c-3-1-6-1-9 1Z"/>',
  };
  const icon = name => `<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">${paths[name]}</svg>`;
  class StudyNavigation extends HTMLElement {
    connectedCallback() {
      if (this.childElementCount) return;
      const page = this.getAttribute('page') || 'library';
      this.innerHTML = `<a class="ui-skip-link" href="#ui-main">Skip to content</a>
        <nav class="ui-navigation" aria-label="Main navigation">
          <div class="ui-nav-links">${[
            ['learn', 'Learn', '/', '#58b614'], ['library', 'Library', '/library', '#1899d6'], ['books', 'Books', '/books', '#e0533d'],
            ['pdf', 'PDF', '/pdf', '#d6a300'], ['video', 'Video', '/video', '#e67e66'], ['story', 'Stories', '/story', '#9069cd'],
          ].map(([key, title, href, color]) => `<a class="ui-nav-link" href="${href}" aria-label="${title}" style="--nav-color:${color}" ${key === page ? 'aria-current="page"' : ''}>${icon(key)}<span class="ui-nav-label-${key}">${title}</span></a>`).join('')}</div>
        </nav>`;

      // Pre-warm route when hovering or touching any navigation link
      this.querySelectorAll('.ui-nav-link').forEach(link => {
        const prewarm = () => {
          const href = link.getAttribute('href');
          if (href && !document.querySelector(`link[rel="prefetch"][href="${href}"]`)) {
            const l = document.createElement('link');
            l.rel = 'prefetch';
            l.href = href;
            l.as = 'document';
            document.head.appendChild(l);
          }
        };
        link.addEventListener('pointerenter', prewarm, { passive: true, once: true });
        link.addEventListener('touchstart', prewarm, { passive: true, once: true });
      });
    }
  }
  if (!customElements.get('study-navigation')) customElements.define('study-navigation', StudyNavigation);

  // Warm navigation targets and their initial data only from the home screen.
  // Destinations render these localStorage values immediately, then refresh quietly.
  let isPreloading = false;
  function preloadHomeNavigation() {
    if (isPreloading || location.pathname !== '/' || new URLSearchParams(location.search).has('mode') || new URLSearchParams(location.search).has('deck')) return;
    isPreloading = true;

    ['/library', '/books', '/create', '/pdf', '/video', '/story'].forEach(path => {
      if (document.querySelector(`link[rel="prefetch"][href="${path}"]`)) return;
      const link = document.createElement('link');
      link.rel = 'prefetch';
      link.href = path;
      link.as = 'document';
      document.head.appendChild(link);
    });

    const backgroundFetch = (url, save) => fetch(url, { priority: 'low' })
      .then(response => response.ok ? response.json() : null)
      .then(data => { if (data !== null) save(data); })
      .catch(() => {});
    const saveLocal = (key, value) => {
      try { localStorage.setItem(key, JSON.stringify(value)); } catch (e) {}
    };
    const saveBoth = (sessionKey, localKey, value) => {
      const json = JSON.stringify(value);
      try { sessionStorage.setItem(sessionKey, json); } catch (e) {}
      try { localStorage.setItem(localKey, json); } catch (e) {}
    };

    // The home screen loads /home-data itself. Preload the other destinations' data.
    backgroundFetch('/pdfs', data => { if (Array.isArray(data)) saveLocal('pdfs_cache', data); });
    backgroundFetch('/pdf/folders', data => { if (Array.isArray(data.folders)) saveLocal('pdf_folders_cache', { folders: data.folders }); });
    backgroundFetch('/videos', data => { if (Array.isArray(data.videos)) saveLocal('videos_cache', data.videos); });
    backgroundFetch('/stories/list', data => { if (Array.isArray(data.stories)) saveBoth('cached_stories', 'cached_stories', data.stories); });
    backgroundFetch('/decks', data => { if (Array.isArray(data)) saveBoth('cached_decks_for_stories', 'cached_decks_for_stories', data); });
  }

  const schedulePreload = () => {
    // Start as soon as the initial document is usable; each request is low priority.
    setTimeout(preloadHomeNavigation, 100);
  };
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', schedulePreload, { once: true });
  else schedulePreload();

  function initializePage() {
    const main = document.querySelector('main, #flashApp, #homeDeckList');
    if (main && !document.getElementById('ui-main')) {
      // Keep existing IDs, which are used by each screen's behaviour.
      const target = document.createElement('span');
      target.id = 'ui-main'; target.tabIndex = -1;
      main.prepend(target);
    }
    const progress = document.getElementById('progressText');
    if (progress && !document.getElementById('progressBar')) {
      const track = document.createElement('div');
      track.className = 'ui-progress-track'; track.hidden = true;
      track.setAttribute('role', 'progressbar'); track.setAttribute('aria-label', 'Session progress');
      const fill = document.createElement('div'); fill.className = 'ui-progress-fill'; track.append(fill);
      progress.closest('header')?.append(track);
      const update = () => {
        const match = progress.textContent.match(/(\d+)\s*\/\s*(\d+)/);
        if (!match || Number(match[2]) === 0) { track.hidden = true; return; }
        const max = Number(match[2]), value = Math.min(Number(match[1]), max);
        track.hidden = false; track.setAttribute('aria-valuemin', '0');
        track.setAttribute('aria-valuemax', String(max)); track.setAttribute('aria-valuenow', String(value));
        fill.style.width = `${value / max * 100}%`;
      };
      new MutationObserver(update).observe(progress, { childList: true, characterData: true, subtree: true });
      update();
    }
    const back = document.getElementById('backBtn');
    if (back && !back.hasAttribute('aria-label')) back.setAttribute('aria-label', 'Back');
    for (const [id, label] of [['createStoryBtn', 'Create story'], ['addVideoBtn', 'Add video']]) {
      document.getElementById(id)?.setAttribute('aria-label', label);
    }
  }
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', initializePage);
  else initializePage();
})();
