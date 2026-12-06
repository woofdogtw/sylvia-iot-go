'use strict';

/**
 * Generates the coverage badge SVG.
 *
 * Usage:
 *
 *     node badge.js <percent|coverage-summary.json> <output.svg>
 *
 * The first argument is the line coverage percentage (such as `90.24`) or the `json-summary`
 * report of nyc (`total.lines.pct` is used). The percentage is rounded to one decimal place, such
 * as `90.2%`. The style is the same as the badge of `lcov_badge_generator`: the `coverage` label
 * and the green (`#4c1`) value.
 */

const fs = require('fs');

const LABEL = 'coverage';
const LABEL_WIDTH = 64;
const COLOR = '#4c1';
const PADDING = 10;

/** Approximate character widths of 11px Verdana. */
const CHAR_WIDTHS = { '.': 4, '%': 11 };
const DIGIT_WIDTH = 7;

/**
 * @param {string} arg
 * @returns {number}
 */
function readPercent(arg) {
  const value = arg.endsWith('.json')
    ? JSON.parse(fs.readFileSync(arg, 'utf8')).total.lines.pct
    : Number(arg);
  if (typeof value !== 'number' || !Number.isFinite(value) || value < 0 || value > 100) {
    throw Error(`invalid coverage percentage: ${arg}`);
  }
  return value;
}

/**
 * @param {string} text
 * @returns {number}
 */
function textWidth(text) {
  let width = 0;
  for (const c of text) {
    width += CHAR_WIDTHS[c] || DIGIT_WIDTH;
  }
  return width;
}

/**
 * @param {string} value
 * @returns {string}
 */
function svg(value) {
  const valueWidth = textWidth(value) + PADDING;
  const width = LABEL_WIDTH + valueWidth;
  const labelX = LABEL_WIDTH / 2;
  const valueX = LABEL_WIDTH + valueWidth / 2;
  return `<svg xmlns="http://www.w3.org/2000/svg" width="${width}" height="20">
  <linearGradient id="smooth" x2="0" y2="100%">
    <stop offset="0" stop-color="#bbb" stop-opacity=".1"/>
    <stop offset="1" stop-opacity=".1"/>
  </linearGradient>
  <mask id="round">
    <rect width="${width}" height="20" rx="3" fill="#fff"/>
  </mask>
  <g mask="url(#round)">
    <rect width="${LABEL_WIDTH}" height="20" fill="#555"/>
    <rect x="${LABEL_WIDTH}" width="${valueWidth}" height="20" fill="${COLOR}"/>
    <rect width="${width}" height="20" fill="url(#smooth)"/>
  </g>
  <g fill="#fff" text-anchor="middle" font-family="DejaVu Sans,Verdana,Geneva,sans-serif" font-size="11">
    <text x="${labelX}" y="15" fill="#010101" fill-opacity=".3">${LABEL}</text>
    <text x="${labelX}" y="14">${LABEL}</text>
    <text x="${valueX}" y="15" fill="#010101" fill-opacity=".3">${value}</text>
    <text x="${valueX}" y="14">${value}</text>
  </g>
</svg>
`;
}

const [input, output] = process.argv.slice(2);
if (!input || !output) {
  console.error('usage: node badge.js <percent|coverage-summary.json> <output.svg>');
  process.exit(1);
}
const value = `${readPercent(input).toFixed(1)}%`;
fs.writeFileSync(output, svg(value));
console.log(`${output}: ${value}`);
