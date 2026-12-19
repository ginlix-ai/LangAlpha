// Minifies the built index.html: its comments, the whitespace in <head>, and
// its inline scripts. Its inline <style> arrives minified already: Vite runs it
// through the CSS pipeline.
//
// The document is the one file the app never lets a browser cache (stale-build
// recovery refetches it on every load), so every byte of it is paid on every
// visit. Its source keeps the long comments that explain each inline script;
// the build drops them. The source stays as it is because the unit tests and the
// dev server read it.
//
// The inline scripts run before the bundle, and the stale-build one is the
// recovery for a bundle that failed, so they are minified to ES5: esbuild's
// `es5` target lowers the newer syntax it can and fails on the rest, so a script
// that would not parse on the oldest browsers fails the build instead of
// disabling recovery there. The locale preload is left as it is: scripts/locale-preload.ts
// writes it minified, and it may use newer syntax since the entry it races is a
// module. Scripts with any attribute (the module entry, JSON) are untouched.
//
// Runs last among the build's html hooks, so it sees what the others wrote in
// (the frame policy, the title, the preconnect, the locale preload).

import { basename } from 'node:path';
import { transformSync } from 'esbuild';
import type { Plugin } from 'vite';
import { CATALOG_URL } from '../locale-preload.ts';

// A comment, or a script or style element with its attributes and body. One
// scan, so a tag a comment mentions is never read as an element.
const TOKEN = /<!--[\s\S]*?-->|<(script|style)\b([^>]*)>([\s\S]*?)<\/\1\s*>/gi;
const HEAD_END = /<\/head\s*>/i;

/** An inline pre-boot script as the build ships it: minified, ES5. */
export function minifyInlineScript(code: string): string {
  let out: string;
  try {
    out = transformSync(code, { loader: 'js', minify: true, target: 'es5', legalComments: 'none', charset: 'utf8' }).code.trim();
  } catch (error) {
    throw new Error(`index.html: an inline script does not compile to ES5, which the pre-boot scripts must be\n${(error as Error).message}`, { cause: error });
  }
  // Either would end or reparse the element around the script.
  if (/<\/script|<!--/i.test(out)) throw new Error('index.html: a minified inline script contains </script or <!--');
  return out;
}

/** Markup between tokens. In <head> whitespace between elements renders nothing. */
function minifyMarkup(markup: string, inHead: boolean): string {
  if (!inHead) return markup;
  const end = markup.search(HEAD_END);
  const head = end < 0 ? markup : markup.slice(0, end);
  return head.trim().replace(/>\s+</g, '><') + (end < 0 ? '' : markup.slice(end));
}

export function minifyHtml(html: string): string {
  let out = '';
  let last = 0;
  let inHead = true;
  for (const m of html.matchAll(TOKEN)) {
    const [whole, tag, attrs, body] = m;
    const markup = html.slice(last, m.index);
    out += minifyMarkup(markup, inHead);
    if (HEAD_END.test(markup)) inHead = false;
    last = m.index + whole.length;
    if (!tag) {
      // A comment: dropped.
    } else if (tag.toLowerCase() === 'style' || attrs.trim() !== '' || !body.trim() || body.search(CATALOG_URL) >= 0) {
      out += whole;
    } else {
      out += `<script>${minifyInlineScript(body)}</script>`;
    }
  }
  return out + minifyMarkup(html.slice(last), inHead);
}

/** Build-only: the dev server serves index.html as written. List it last. */
export function minifyIndexHtml(): Plugin {
  return {
    name: 'la-minify-index-html',
    apply: 'build',
    transformIndexHtml: {
      order: 'post',
      handler: (html, ctx) => (basename(ctx.filename) === 'index.html' ? minifyHtml(html) : html),
    },
  };
}
