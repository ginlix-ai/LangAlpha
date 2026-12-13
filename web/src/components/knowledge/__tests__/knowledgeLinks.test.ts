import { describe, expect, it } from 'vitest';
import { readDriveLocation } from '@/lib/driveLinks';
import { knowledgeHref, titleFromName } from '../knowledgeLinks';

describe('knowledgeHref', () => {
  it('is the Drive with no base named', () => {
    expect(knowledgeHref()).toBe('/drive');
    expect(knowledgeHref({ entry: 'e-1' })).toBe('/drive');
  });

  it('names a base as a space of the Drive', () => {
    expect(knowledgeHref({ space: 'sp-1' })).toBe('/drive?space=sp-1');
  });

  it('adds an entry beside the space', () => {
    expect(knowledgeHref({ space: 'sp-1', entry: 'e-1' })).toBe('/drive?space=sp-1&entry=e-1');
  });

  it('reads back as the Drive reads its place, the entry beside it', () => {
    const href = knowledgeHref({ space: 'sp-1', entry: 'e-1', at: { dir: 'a', pane: true } });
    const params = new URL(href, 'http://x').searchParams;
    expect(params.get('entry')).toBe('e-1');
    expect(readDriveLocation(params)).toMatchObject({ space: 'sp-1', dir: 'a', pane: true, file: null });
  });

  it('writes the Drive place only inside an entry, and never the Drive space', () => {
    const at = { space: 'kb-org', file: 'a/b.md', version: 2 };
    const inside = new URL(knowledgeHref({ space: 'sp-1', entry: 'e-1', at }), 'http://x').searchParams;
    expect(inside.get('space')).toBe('sp-1');
    expect(inside.get('file')).toBe('a/b.md');
    expect(inside.get('v')).toBe('2');
    const outside = new URL(knowledgeHref({ space: 'sp-1', at }), 'http://x').searchParams;
    expect(outside.has('file')).toBe(false);
    expect(outside.has('v')).toBe(false);
  });
});

describe('titleFromName', () => {
  it('drops a file\'s extension', () => {
    expect(titleFromName('report.final.md', 'file')).toBe('report.final');
  });

  it('keeps a file with no extension, or a leading dot, whole', () => {
    expect(titleFromName('README', 'file')).toBe('README');
    expect(titleFromName('.env', 'file')).toBe('.env');
  });

  it('keeps a folder\'s name whole', () => {
    expect(titleFromName('notes.v2', 'folder')).toBe('notes.v2');
  });
});
