import { describe, expect, it } from 'vitest';
import type { KnowledgeEntry, KnowledgeEntriesPage } from '@/types/knowledge';
import { entriesOf } from '../useKnowledge';

const entry = (id: string): KnowledgeEntry => ({
  root_entry_id: id,
  path: `${id}.md`,
  kind: 'file',
  memo: false,
  title: id,
  summary: '',
  publisher_id: 'u-1',
  publisher_name: 'Mia',
  yours: true,
  may_change: true,
  seq: 1,
  published_at: '2026-11-01T00:00:00Z',
  first_published_at: '2026-11-01T00:00:00Z',
  source: null,
  source_changed: null,
});

describe('entriesOf', () => {
  it('flattens the pages read so far, in order', () => {
    const pages: KnowledgeEntriesPage[] = [
      { entries: [entry('a'), entry('b')], next_cursor: 'c' },
      { entries: [entry('c')], next_cursor: null },
    ];
    expect(entriesOf(pages).map((e) => e.root_entry_id)).toEqual(['a', 'b', 'c']);
  });

  it('is empty before any page is read', () => {
    expect(entriesOf(undefined)).toEqual([]);
  });
});
