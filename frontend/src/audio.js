import { useEffect, useRef, useState } from 'react';

// Audio for the cards in view, downloaded before it is needed.
const clips = new Map();
const source = text => '/tts?lang=de&text=' + encodeURIComponent(text);

export function preloadAudio(texts) {
  const wanted = new Set(texts.filter(Boolean));
  for (const [text, clip] of clips) {
    if (wanted.has(text)) continue;
    if (clip.url) URL.revokeObjectURL(clip.url);
    clips.delete(text);
  }
  for (const text of wanted) {
    if (clips.has(text)) continue;
    const clip = {};
    clips.set(text, clip);
    fetch(source(text)).then(response => {
      if (!response.ok) throw new Error('Audio unavailable');
      return response.blob();
    }).then(blob => {
      // The card may have moved on while this was downloading.
      if (clips.get(text) === clip) clip.url = URL.createObjectURL(blob);
    }).catch(() => { if (clips.get(text) === clip) clips.delete(text); });
  }
}

// Plays from the server when a clip is not ready, so a tap always works.
export function audioSource(text) {
  return clips.get(text)?.url || source(text);
}

// One player for a screen: a new clip always stops the previous one.
export function useSpeaker() {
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
