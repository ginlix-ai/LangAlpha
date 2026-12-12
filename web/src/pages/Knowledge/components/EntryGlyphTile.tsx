import { FileText, Folder, MessagesSquare } from 'lucide-react';
import { EntryGlyph } from '@/pages/Drive/components/EntryGlyph';
import { nameOf } from '@/pages/Drive/drivePaths';
import type { KnowledgeEntry } from '@/types/knowledge';

/** What an entry is, as its list row and header draw it. */
export type EntryShape = 'file' | 'folder' | 'memo' | 'thread';

/**
 * An entry's shape: a folder, a memo, a thread (only its publisher sees the
 * source say so; to others a thread is the Markdown file it was published
 * as) or a file.
 */
export function entryShape(entry: KnowledgeEntry): EntryShape {
  if (entry.kind === 'folder') return 'folder';
  if (entry.source?.kind === 'thread') return 'thread';
  return entry.memo ? 'memo' : 'file';
}

export function EntryGlyphTile({ entry }: { entry: KnowledgeEntry }) {
  const shape = entryShape(entry);
  return (
    <div className="knowledge-tile" aria-hidden="true">
      {shape === 'folder' ? <Folder className="h-4 w-4" />
        : shape === 'thread' ? <MessagesSquare className="h-4 w-4" />
        : shape === 'memo' ? <FileText className="h-4 w-4" />
        : <EntryGlyph name={nameOf(entry.path)} className="h-4 w-4" />}
    </div>
  );
}
