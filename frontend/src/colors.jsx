import React from 'react';

const COLORS = 16; // The same palette as Stories.
const escape = text => text.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');

// Give the matching words of a line and its translation the same color.
export function colored(text, pairs, side) {
  const spots = [];
  // Longer phrases first, so "zu viel" wins over "zu".
  const parts = (pairs || []).flatMap((pair, color) => pair[side].map(part => ({ part, color: color % COLORS })))
    .sort((a, b) => b.part.length - a.part.length);
  for (const { part, color } of parts) {
    const pattern = new RegExp('(?<![\\p{L}\\p{N}])' + escape(part) + '(?![\\p{L}\\p{N}])', 'giu');
    for (const match of text.matchAll(pattern)) {
      const start = match.index, end = start + match[0].length;
      if (spots.some(spot => start < spot.end && end > spot.start)) continue;
      spots.push({ start, end, color });
      break;
    }
  }
  spots.sort((a, b) => a.start - b.start);
  const result = [];
  let last = 0;
  for (const { start, end, color } of spots) {
    result.push(text.slice(last, start), <mark key={start} className={'match match-' + color}>{text.slice(start, end)}</mark>);
    last = end;
  }
  return [...result, text.slice(last)];
}
