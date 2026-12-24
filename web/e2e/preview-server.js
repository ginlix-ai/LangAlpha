/**
 * `vite preview` for the e2e builds, with the hashed chunks served straight
 * from a listing taken once.
 *
 * On a case-insensitive disk (macOS) vite preview checks each request's case
 * by listing its directory, synchronously, and the build's assets directory
 * holds over a thousand files. That listing was two thirds of the server's
 * work: one process answered about 1,000 requests a second, every test opens
 * its page cold (a new context has no cache), and a page takes 450 to 550
 * chunks, so at eight workers a page waited 4-6 s for its own scripts and
 * missed the first assertion after `goto`. A name taken from this listing is
 * already the right case. Everything else (the page, the version file, a
 * name not in the listing) still goes through vite preview. The perf
 * benchmarks' build is served the same way, its chunks uncompressed.
 *
 * Usage: node e2e/preview-server.js --port <port> --outDir <dir>
 */
import fs from 'node:fs';
import path from 'node:path';
import { pipeline } from 'node:stream';
import { parseArgs } from 'node:util';
import { preview } from 'vite';

const { values } = parseArgs({ options: { port: { type: 'string' }, outDir: { type: 'string' } } });
const port = Number(values.port);
const outDir = values.outDir;
if (!port || !outDir) throw new Error('usage: node e2e/preview-server.js --port <port> --outDir <dir>');

const TYPES = {
  js: 'text/javascript',
  mjs: 'text/javascript',
  css: 'text/css',
  woff2: 'font/woff2',
  woff: 'font/woff',
  ttf: 'font/ttf',
};

/** @type {import('vite').Plugin} */
const listedAssets = {
  name: 'e2e-listed-assets',
  // Middleware added here runs after preview's CORS and host checks and
  // before its own static files.
  configurePreviewServer(server) {
    const dir = path.resolve(server.config.root, server.config.build.outDir, 'assets');
    const names = new Set(fs.readdirSync(dir));
    const prefix = `${server.config.base}assets/`;
    server.middlewares.use((req, res, next) => {
      if (req.method !== 'GET' || !req.url?.startsWith(prefix)) return next();
      const name = decodeURIComponent(req.url.slice(prefix.length).split(/[?#]/)[0]);
      const type = TYPES[name.slice(name.lastIndexOf('.') + 1)];
      if (!type || !names.has(name)) return next();
      const file = path.join(dir, name);
      res.setHeader('Content-Type', type);
      res.setHeader('Content-Length', fs.statSync(file).size);
      // A failed read or a request the page dropped closes both ends.
      pipeline(fs.createReadStream(file), res, () => {});
    });
  },
};

await preview({
  build: { outDir },
  preview: { port, strictPort: true },
  logLevel: 'error',
  plugins: [listedAssets],
});
