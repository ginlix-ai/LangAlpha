// @vitest-environment node
import { describe, expect, it } from 'vitest';
import path from 'node:path';
import { packFileChange } from '../../../scripts/vite-plugins/packs';

/**
 * What a running dev server makes of a file under `src/packs/` that appears
 * or goes: a selected pack's slot file changes that slot's list, its copy
 * changes the catalogs, and anything else is an ordinary module.
 */

const SRC = path.resolve(__dirname, '../..');
const at = (file: string) => path.join(SRC, 'packs', file);
const change = (file: string, names: readonly string[] = ['finance']) => packFileChange(SRC, names, at(file));

describe('packFileChange', () => {
  it('reads a slot file of a selected pack as its slot', () => {
    expect(change('finance/slots/chatStatus.ts')).toEqual({ kind: 'slot', slot: 'chatStatus' });
    expect(change('finance/slots/shell.tsx')).toEqual({ kind: 'slot', slot: 'shell' });
  });

  it('reads a namespace folder, its catalogs, a fragment and copy.json as the copy', () => {
    for (const file of ['finance/locales/orders', 'finance/locales/orders/en-US.json', 'finance/locales/+settings/zh-CN.json', 'finance/locales/copy.json']) {
      expect(change(file)).toEqual({ kind: 'locales' });
    }
  });

  it('reads base’s list of copy sites as the copy, since the defines come from it', () => {
    expect(change('slots/copySites.d.ts')).toEqual({ kind: 'locales' });
    expect(change('slots/copySites.d.ts', [])).toEqual({ kind: 'locales' });
  });

  it('ignores a pack the build does not select, base’s side of the seam, and the pack’s other files', () => {
    expect(change('finance/slots/chatStatus.ts', [])).toBeNull();
    expect(change('slots/chatStatus.ts')).toBeNull();
    expect(change('finance/chat/QuoteCard.tsx')).toBeNull();
    expect(change('finance/slots/__tests__/chat.test.ts')).toBeNull();
    expect(change('finance/slots/chat.test.ts')).toBeNull();
    expect(change('finance/locales/orders/notes.md')).toBeNull();
    expect(change('finance/wire.ts')).toBeNull();
  });
});
