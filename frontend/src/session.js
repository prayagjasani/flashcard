// Remembers the review in progress so a refresh returns to the same card.
// It lasts until the tab closes, the day ends, or no cards are left.
const KEY = 'review_session';
const today = () => new Date().toDateString();

export function readSession() {
  try {
    const saved = JSON.parse(sessionStorage.getItem(KEY));
    return saved?.day === today() ? saved : null;
  } catch { return null; }
}

export const isSame = (saved, card) => !!saved && !!card && saved.id === card.id && saved.due === card.due;

// Progress on a card is kept only while that same card is open.
export function saveSession(card, progress = {}) {
  const old = readSession();
  const kept = isSame(old, card) ? old : {};
  try {
    sessionStorage.setItem(KEY, JSON.stringify({ ...kept, ...progress, day: today(), id: card.id, due: card.due }));
  } catch { /* Reviews still work without storage. */ }
}

export function clearSession() {
  try { sessionStorage.removeItem(KEY); } catch { /* Nothing was stored. */ }
}
