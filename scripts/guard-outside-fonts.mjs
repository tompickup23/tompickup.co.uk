/* Outside font guard (postbuild). The privacy and cookies pages say fonts are
 * served from this site and that no font request goes to a third party. Two
 * embedded pages broke that unnoticed until 24 December 2026, because each came
 * from a generated template that linked Google Fonts.
 *
 * Reads every page, stylesheet, script and SVG in dist/ and fails the build on:
 *   1. a <link> to another host that loads or prepares a stylesheet or font;
 *   2. an @import of a stylesheet on another host;
 *   3. a font file on another host, in CSS or in a script;
 *   4. an address on a known font service, however it is written.
 *
 * Usage: node scripts/guard-outside-fonts.mjs [folder]   (default dist)
 */
import fs from 'node:fs';
import path from 'node:path';

const root = process.argv[2] ?? 'dist';
const OWN = new Set(['tompickup.co.uk', 'www.tompickup.co.uk']);
const outside = (url) => {
  const host = url.trim().match(/^(?:https?:)?\/\/([^/?#:\s]+)/i)?.[1].toLowerCase();
  return Boolean(host) && !OWN.has(host);
};
const attr = (tag, name) => {
  const m = tag.match(new RegExp(`\\s${name}\\s*=\\s*(?:"([^"]*)"|'([^']*)'|([^\\s>]+))`, 'i'));
  return m ? (m[1] ?? m[2] ?? m[3]) : '';
};

const FONT_SERVICE = /(?:https?:)?\\?\/\\?\/(?:fonts\.(?:googleapis|gstatic|bunny|cdnfonts)\.(?:com|net)|use\.typekit\.net|p\.typekit\.net|use\.fontawesome\.com|fast\.fonts\.net|api\.fontshare\.com|rsms\.me\/inter)[^\s"'<>)]*/gi;
const FONT_FILE = /(?:https?:)?\/\/[^\s"'<>()\\]+\.(?:woff2?|ttf|otf|eot)\b/gi;
const FONT_FACE = /@font-face\s*\{[^}]*\}/gi;
const CSS_URL = /url\(\s*["']?([^"')\s]+)/gi;
const IMPORT = /@import\s*(?:url\(\s*)?["']?([^"')\s;]+)/gi;

function check(text, isMarkup) {
  const hits = new Set();
  if (isMarkup) {
    for (const [tag] of text.matchAll(/<link\b[^>]*>/gi)) {
      const href = attr(tag, 'href');
      if (!outside(href)) continue;
      const rel = attr(tag, 'rel').toLowerCase().split(/\s+/);
      const as = attr(tag, 'as').toLowerCase();
      // A preconnect names no file type, so any outside one is refused: none is needed today.
      if (rel.some((r) => ['stylesheet', 'preconnect', 'dns-prefetch'].includes(r)) || ['font', 'style'].includes(as)) {
        hits.add(`<link rel="${rel.join(' ')}"> to ${href}`);
      }
    }
  }
  for (const [, url] of text.matchAll(IMPORT)) if (outside(url)) hits.add(`@import of ${url}`);
  // Any outside address inside @font-face, whether or not it ends in a font file type.
  for (const [rule] of text.matchAll(FONT_FACE)) {
    for (const [, url] of rule.matchAll(CSS_URL)) if (outside(url)) hits.add(`font file ${url}`);
  }
  for (const [url] of text.matchAll(FONT_FILE)) if (outside(url)) hits.add(`font file ${url}`);
  for (const [url] of text.matchAll(FONT_SERVICE)) hits.add(`font service ${url}`);
  return hits;
}

const files = fs
  .readdirSync(root, { recursive: true })
  .filter((f) => /\.(?:html|css|m?js|svg)$/i.test(f));
if (!files.some((f) => f.endsWith('.html'))) {
  console.error(`Outside font guard failed: no built pages found in ${root}`);
  process.exit(1);
}

const problems = [];
for (const file of files) {
  const text = fs.readFileSync(path.join(root, file), 'utf8');
  for (const hit of check(text, /\.(?:html|svg)$/i.test(file))) problems.push(`${file}: ${hit}`);
}

if (problems.length) {
  console.error(`Outside font guard failed. Fonts and stylesheets must come from this site:\n  ${problems.join('\n  ')}`);
  process.exit(1);
}
console.log(`Outside font guard: ok (${files.length} files, no font or stylesheet on another host)`);
