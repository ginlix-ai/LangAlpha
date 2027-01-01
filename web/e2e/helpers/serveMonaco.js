import fs from 'node:fs';
import path from 'node:path';

const MONACO_MIN = path.resolve(import.meta.dirname, '../../node_modules/monaco-editor/min');

// Monaco's AMD build, which the app loads from its CDN, served from the
// installed package instead, so a spec that types into the editor runs offline.
export async function serveMonacoLocally(page) {
  await page.route(/cdn\.jsdelivr\.net\/npm\/monaco-editor@[^/]+\/min\//, (route) => {
    const rel = new URL(route.request().url()).pathname.replace(/^.*?\/min\//, '');
    const file = path.join(MONACO_MIN, rel);
    if (!file.startsWith(MONACO_MIN + path.sep) || !fs.existsSync(file)) return route.fulfill({ status: 404 });
    return route.fulfill({ path: file });
  });
}
