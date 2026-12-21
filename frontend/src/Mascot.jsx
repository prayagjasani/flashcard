import React from 'react';
import './mascot.css';

// An original little monster riding an open book, drawn and animated with SVG and CSS.
const star = 'M0-9 2.4-2.8 9-2.4 3.9 1.8 5.6 8.4 0 4.7-5.6 8.4-3.9 1.8-9-2.4-2.4-2.8Z';
const stars = [[34, 150, 1.1], [292, 74, 1], [274, 236, .8], [62, 248, .7], [196, 20, .8]];
const dots = [[18, 108], [52, 190], [128, 26], [240, 34], [306, 128], [300, 196], [22, 224], [160, 266]];
const letters = [['ä', 38, 126, '#1cb0f6'], ['ß', 284, 166, '#ff5fa2'], ['ü', 262, 44, '#9b5de5']];

export default function Mascot() {
  return <svg className="mascot" viewBox="0 0 320 272" aria-hidden="true">
    {dots.map(([x, y], i) => <circle key={i} cx={x} cy={y} r="2.6" fill="#17201a"/>)}
    {stars.map(([x, y, size], i) => <g key={i} transform={`translate(${x} ${y}) scale(${size})`}>
      <path className="m-star" style={{ animationDelay: i * -.7 + 's' }} d={star}/></g>)}
    {letters.map(([letter, x, y, color], i) => <g key={letter} className="m-letter" style={{ animationDelay: i * -1.3 + 's' }}>
      <text x={x} y={y} fill={color}>{letter}</text></g>)}
    <g className="m-speed" fill="none"><path d="M96 252h34M146 260h42M206 250h26"/></g>

    <g className="m-fly">
      <g className="m-page m-left">
        <path fill="#7b3fe4" d="M160 212Q112 190 54 204L46 234Q112 218 160 242Z"/>
        <path fill="#fff" d="M160 204Q114 180 62 194L56 222Q114 208 160 232Z"/>
        <path fill="none" className="m-thin" d="M80 203q30-4 58 9M77 213q32-4 60 8"/>
      </g>
      <g className="m-page m-right">
        <path fill="#7b3fe4" d="M160 212Q208 190 266 204L274 234Q208 218 160 242Z"/>
        <path fill="#fff" d="M160 204Q206 180 258 194L264 222Q206 208 160 232Z"/>
        <path fill="none" className="m-thin" d="M240 203q-30-4-58 9M243 213q-32-4-60 8"/>
      </g>

      <g className="m-body">
        <g className="m-wave"><path fill="#ff7a3d" d="M196 142C214 140 226 126 230 106C232 95 247 96 248 108C249 134 226 162 200 166Z"/>
          <path fill="none" className="m-thin" d="M236 104v9M243 105v8"/></g>
        <path fill="#ffc800" d="M126 92Q112 78 118 60Q134 68 142 84ZM194 92Q208 78 202 60Q186 68 178 84Z"/>
        <path fill="#ff7a3d" d="M112 202C100 138 114 80 160 80C206 80 220 138 208 202Q196 210 184 203Q172 212 160 204Q148 212 136 203Q124 210 112 202Z"/>
        <path fill="#ffd9a8" d="M132 200C126 172 138 160 160 160C182 160 194 172 188 200Q174 208 160 202Q146 208 132 200Z"/>
        <path fill="#ff7a3d" d="M122 146C104 152 100 176 116 186C126 192 136 182 128 174C122 168 126 162 132 160Z"/>
        <g className="m-eyes">
          <circle cx="142" cy="116" r="17" fill="#fff"/><circle cx="179" cy="114" r="13" fill="#fff"/>
          <g className="m-look"><circle cx="145" cy="117" r="7.5" fill="#17201a"/><circle cx="181" cy="115" r="6" fill="#17201a"/>
            <circle cx="148" cy="114" r="2.4" fill="#fff" stroke="none"/><circle cx="183" cy="113" r="2" fill="#fff" stroke="none"/></g>
        </g>
        <path fill="#8d1f3c" d="M140 139Q160 146 182 137Q180 158 161 158Q143 158 140 139Z"/>
        <path fill="#fff" d="M150 142l3 8 7-7Z"/>
        <path fill="#ff7a3d" d="M132 200q-2 20 8 22q12 1 10-20M170 202q-2 20 10 20q11-2 8-22"/>
      </g>
    </g>

    <g className="m-bubble">
      <path fill="#fff" d="M24 18Q24 8 36 8H104Q116 8 116 20V46Q116 58 104 58H96L104 76 78 58H36Q24 58 24 46Z"/>
      <text className="m-say" x="70" y="42">Hallo!</text>
      <text className="m-say m-later" x="70" y="42">Los!</text>
    </g>
  </svg>;
}
