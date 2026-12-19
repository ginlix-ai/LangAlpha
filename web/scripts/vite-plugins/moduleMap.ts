import fs from 'node:fs';
import path from 'node:path';
import type { Plugin, Rollup } from 'vite';

/**
 * With `MODULE_MAP=<file>`, writes each emitted chunk, named without its hash,
 * with its size and the bytes each module renders into it. Two builds compared
 * this way show a module moving between chunks, which sizes alone hide, and
 * `scripts/check-pack-boundary.mjs` reads it to find pack code in a build.
 */
export function moduleMap(file: string | undefined, root: string): Plugin {
  return {
    name: 'la-module-map',
    apply: 'build',
    generateBundle: {
      order: 'post',
      handler(_options, bundle) {
        if (!file) return;
        const chunks = Object.values(bundle).filter((c): c is Rollup.OutputChunk => c.type === 'chunk');
        const map = chunks
          .map((chunk) => ({
            // The bundler's own name for it, which the file name adds its hash to.
            name: `${chunk.name}.js`,
            bytes: Buffer.byteLength(chunk.code),
            modules: Object.fromEntries(
              Object.entries(chunk.modules).map(([id, info]) => [
                id.startsWith('\0') ? id.slice(1) : path.relative(root, id).split(path.sep).join('/'),
                info.renderedLength,
              ]),
            ),
          }))
          .sort((a, b) => a.name.localeCompare(b.name) || a.bytes - b.bytes);
        fs.writeFileSync(file, `${JSON.stringify(map, null, 1)}\n`);
      },
    },
  };
}
