// The product's name and art in the build. `VITE_BRAND_NAME` titles the page;
// `VITE_BRAND_ASSETS` names a folder holding every file in BRAND_FILES under
// these names. With neither set the build is the app's own: the page keeps the
// title index.html carries, the app's logos come from src/assets/img and the
// page's icons from public/.
//
// The folder reaches the build three ways: the app imports its logos through
// `@brand-assets/` (src/config/brandAssets.ts), a file public/ also serves is
// written over public's copy at the same path, so index.html's icon links and
// the theme's swap of them need no change, and `<file>.svg?mark` reads the
// outline of a logo for the components that draw it inline in currentColor.

import fs from 'node:fs';
import path from 'node:path';
import { searchForWorkspaceRoot, type Plugin } from 'vite';

/** Every file a brand folder holds. */
export const BRAND_FILES = [
  'logo.svg',
  'logo-dark.svg',
  'logo-favicon.svg',
  'logo-favicon-dark.svg',
  'logo_words.png',
  'logo_words.svg',
] as const;

/** The files public/ serves at the site's root, which a brand folder replaces there. */
const SERVED = ['logo-favicon.svg', 'logo-favicon-dark.svg', 'logo_words.png', 'logo_words.svg'];

const ALIAS = /^@brand-assets\//;
const MARK = /\.svg\?mark$/;
const TITLE = /<title>[^<]*<\/title>/;

const LINECAPS = new Set(['butt', 'round', 'square']);

export interface BrandMark {
  viewBox: string;
  paths: { d: string; linecap?: 'butt' | 'round' | 'square' }[];
}

/**
 * A logo's outline: its viewBox and each `<path>`'s `d`, with its own linecap.
 * Fills and strokes are left out, since the components that draw it stroke
 * every path in the color around them; a shape that is not a path (the
 * favicon's tile) is not part of the mark.
 */
export function readMark(svg: string, file: string): BrandMark {
  const viewBox = /<svg\b[^>]*\bviewBox="([^"]+)"/.exec(svg)?.[1];
  const paths = [...svg.matchAll(/<path\b[^>]*>/g)].map(([tag]) => {
    const d = /\sd="([^"]+)"/.exec(tag)?.[1];
    if (!d) throw new Error(`[brand] ${file} has a <path> with no d`);
    const linecap = /\sstroke-linecap="([^"]+)"/.exec(tag)?.[1];
    return linecap && LINECAPS.has(linecap) ? { d, linecap: linecap as BrandMark['paths'][number]['linecap'] } : { d };
  });
  if (!viewBox || paths.length === 0) throw new Error(`[brand] ${file} needs a viewBox and at least one <path> to draw as the mark`);
  return { viewBox, paths };
}

function escapeHtml(text: string): string {
  return text.replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;');
}

/** index.html titled with the product's name, or as it is when the build names none. */
export function withTitle(html: string, name: string | undefined): string {
  if (!name) return html;
  if (!TITLE.test(html)) throw new Error('index.html has no <title> for the product name');
  // A function, since a replacement string reads `$&` and `$'` in the name as parts of the match.
  return html.replace(TITLE, () => `<title>${escapeHtml(name)}</title>`);
}

/**
 * @param assets `VITE_BRAND_ASSETS`: a folder, relative to `root` unless absolute.
 * @param name `VITE_BRAND_NAME`.
 */
export function brand(assets: string | undefined, name: string | undefined, root: string): Plugin {
  const folder = assets ? path.resolve(root, assets) : null;
  if (folder) {
    const missing = BRAND_FILES.filter((file) => !fs.existsSync(path.join(folder, file)));
    if (missing.length) throw new Error(`[brand] VITE_BRAND_ASSETS=${assets} lacks ${missing.join(', ')}`);
  }
  const art = folder ?? path.resolve(root, 'src/assets/img');
  return {
    name: 'la-brand',
    enforce: 'pre',
    config: () => ({
      resolve: { alias: [{ find: ALIAS, replacement: `${art}/` }] },
      // The dev server serves a folder outside the project only when allowed,
      // and an allow list replaces the default one, so it names both.
      ...(folder && { server: { fs: { allow: [searchForWorkspaceRoot(root), folder] } } }),
    }),
    // Ahead of Vite's own asset handling, which would take an .svg id for a URL.
    load(id) {
      if (!MARK.test(id)) return null;
      const file = id.replace(/\?mark$/, '');
      this.addWatchFile(file);
      return { code: `export default ${JSON.stringify(readMark(fs.readFileSync(file, 'utf8'), file))};`, moduleType: 'js' };
    },
    transformIndexHtml: {
      order: 'pre',
      handler: (html, ctx) => (path.basename(ctx.filename) === 'index.html' ? withTitle(html, name) : html),
    },
    // public/ is copied into the output before the bundle is written, so a
    // file emitted at the same path replaces its copy.
    generateBundle() {
      if (!folder) return;
      for (const file of SERVED) {
        this.emitFile({ type: 'asset', fileName: file, source: fs.readFileSync(path.join(folder, file)) });
      }
    },
    configureServer(server) {
      if (!folder) return;
      server.middlewares.use((req, res, next) => {
        const file = req.url?.split('?')[0].slice(1);
        if (!file || !SERVED.includes(file)) return next();
        res.setHeader('Content-Type', file.endsWith('.svg') ? 'image/svg+xml' : 'image/png');
        res.end(fs.readFileSync(path.join(folder, file)));
      });
    },
  };
}
