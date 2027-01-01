import { cn } from '@/lib/utils';
import { FoldArrow } from '@/components/ui/fold-arrow';
import type { CatalogFileChange, CatalogOmitted } from '@/types/orgCatalog';
import './FileDiff.css';

/**
 * The words a file's note is chosen from, each surface's own: the skill
 * page's copy loads with its page and the approval dialog's with the app.
 */
export interface FileDiffNotes {
  /** In place of the diff: an empty file. */
  empty: string;
  /** In place of the diff: only the executable bit changed. */
  unchanged: string;
  binary: string;
  tooLarge: string;
  cap: string;
  /** No diff, for a reason this build does not know (a newer server's). */
  other: string;
  /** Beside the path: the executable bit turned on, or off. */
  executable: string;
  notExecutable: string;
}

const OMITTED: Record<CatalogOmitted, keyof FileDiffNotes> = { binary: 'binary', too_large: 'tooLarge', cap: 'cap' };

const known = (omitted: string): omitted is CatalogOmitted => Object.hasOwn(OMITTED, omitted);

/** What shows in place of a diff with no lines. */
function noteFor(file: CatalogFileChange, notes: FileDiffNotes): string {
  // An empty diff of a changed file is its executable bit alone; of an added or removed one, an empty file.
  if (file.diff === '') return file.change === 'changed' && file.mode ? notes.unchanged : notes.empty;
  return file.omitted != null && known(file.omitted) ? notes[OMITTED[file.omitted]] : notes.other;
}

/** A unified diff, its added, removed and hunk lines marked. */
export function DiffText({ text }: { text: string }) {
  const lines = text.split('\n');
  // The file headers are told by their place, above the first hunk: below it a
  // changed line can start with `---` or `+++` too.
  const firstHunk = lines.findIndex((line) => line.startsWith('@@'));
  return (
    <pre className="file-diff-text">
      {lines.map((line, i) => (
        <span
          key={i}
          className={cn(
            'file-diff-line',
            i > firstHunk && line.startsWith('+') && 'is-add',
            i > firstHunk && line.startsWith('-') && 'is-del',
            line.startsWith('@@') && 'is-hunk',
          )}
        >
          {line || ' '}
        </span>
      ))}
    </pre>
  );
}

/**
 * One file of a comparison, collapsible: the kind of change, the path and a
 * changed executable bit, then the diff, or a note on why there is none.
 */
export function FileDiff({
  file,
  label,
  notes,
  defaultOpen = false,
  wrap = false,
}: {
  file: CatalogFileChange;
  /** The kind of change, in words. */
  label: string;
  notes: FileDiffNotes;
  defaultOpen?: boolean;
  /** Wrap long lines instead of scrolling them sideways, for a narrow surface. */
  wrap?: boolean;
}) {
  return (
    <details className={cn('file-diff', wrap && 'is-wrapped')} open={defaultOpen}>
      <summary>
        <FoldArrow open="details" className="-ml-0.5 size-3 text-(--color-text-quaternary)" />
        <span className={cn('file-diff-kind', `is-${file.change}`)}>{label}</span>
        <code>{file.path}</code>
        {file.mode && <span className="file-diff-mode">{file.mode === '+x' ? notes.executable : notes.notExecutable}</span>}
      </summary>
      {file.diff ? <DiffText text={file.diff} /> : <p className="file-diff-note">{noteFor(file, notes)}</p>}
    </details>
  );
}
