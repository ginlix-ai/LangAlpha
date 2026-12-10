import fs from 'node:fs';
import path from 'node:path';

// Where a build finds its packs: `VITE_PACK_ROOTS`, a comma list of folders
// relative to web/, each holding one folder per pack. Every root sits inside
// web/, so a pack's bare imports resolve from web/node_modules and its `@/`
// imports reach base as one under src/packs/ does.

/** The roots a build reads when `VITE_PACK_ROOTS` is unset. */
export const DEFAULT_PACK_ROOTS: readonly string[] = ['src/packs'];

/**
 * Every root this repository keeps packs in. The typecheck, the unit tests
 * and the import ratchet read all of them whichever a build reads, as the
 * suite runs finance whichever packs a build selects.
 */
export const REPO_PACK_ROOTS: readonly string[] = ['src/packs', 'examples/packs', 'packs'];

/** Folders under a root that hold base's side of the seam, not a pack. */
export const NOT_PACKS: ReadonlySet<string> = new Set(['slots', '__tests__']);

/** The roots a build reads: `VITE_PACK_ROOTS` as a comma list, src/packs when unset, none when empty. */
export function packRoots(value: string | undefined): string[] {
  if (value === undefined) return [...DEFAULT_PACK_ROOTS];
  return value
    .split(',')
    .map((root) => root.trim())
    .filter(Boolean);
}

/** A path as it is named in an error: relative to web/, with forward slashes. */
export function shownPath(webDir: string, file: string): string {
  return path.relative(webDir, file).split(path.sep).join('/');
}

/**
 * Each pack on disk under `roots` (relative to `webDir`) and its folder. A
 * name two roots hold is refused with both folders, since which one a build
 * took would otherwise depend on the order the roots were listed in.
 */
export function packFolders(webDir: string, roots: readonly string[]): Map<string, string> {
  const found = new Map<string, string>();
  for (const root of roots) {
    const dir = path.resolve(webDir, root);
    if (!fs.existsSync(dir) || !fs.statSync(dir).isDirectory()) {
      throw new Error(`[packs] VITE_PACK_ROOTS names "${root}", which is no folder under ${shownPath(path.dirname(webDir), webDir) || '.'}/`);
    }
    for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
      if (!entry.isDirectory() || entry.name.startsWith('.') || NOT_PACKS.has(entry.name)) continue;
      const folder = path.join(dir, entry.name);
      const prior = found.get(entry.name);
      if (prior !== undefined && prior !== folder) {
        throw new Error(`[packs] a pack named "${entry.name}" is in both ${shownPath(webDir, prior)}/ and ${shownPath(webDir, folder)}/; keep one`);
      }
      found.set(entry.name, folder);
    }
  }
  return found;
}
