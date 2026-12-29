/** A memory's text in a field to edit, over its draft (`useMemoryDraft`). */
import { useId } from 'react';
import { useTranslation } from 'react-i18next';
import { Button } from '@/components/ui/button';
import { Textarea } from '@/components/ui/textarea';
import { useLocale } from '@/hooks/useLocale';
import { useNow } from '@/hooks/useNow';
import { relativeTime } from '@/lib/format';
import { MEMORY_FILE_MAX_BYTES } from '@/types/botMemory';
import { RowError } from './rowParts';
import type { MemoryDraft } from './useMemoryDraft';

const MAX_KB = MEMORY_FILE_MAX_BYTES / 1024;

/** The bytes `text` takes as the server stores it. */
function byteSize(text: string): number {
  return new TextEncoder().encode(text).length;
}

/**
 * The draft in a field, with when the text changed, Save and Cancel under it.
 * The buttons come with the first change; `closable`, for a field opened to
 * edit, shows them throughout, since Cancel is what closes it.
 */
export function MemoryEditor({ id, state, savedAt, label, testId, placeholder, hint, movedLine, readOnly = false, closable = false }: {
  id?: string;
  state: MemoryDraft;
  savedAt: string | null;
  /** Names the field where no label element does. */
  label?: string;
  testId?: string;
  placeholder?: string;
  hint?: string;
  /** Said when the bot moved before the save. */
  movedLine?: string;
  readOnly?: boolean;
  closable?: boolean;
}) {
  const { t } = useTranslation();
  const locale = useLocale();
  const now = useNow();
  const noteId = useId();
  const { draft, dirty, error, saving } = state;
  const tooLarge = byteSize(draft) > MEMORY_FILE_MAX_BYTES;
  const changed = savedAt ? relativeTime(savedAt, locale, now) : '';
  const errorLine = error === 'moved' ? movedLine
    : error === 'changed' ? t('bots:memory.changedSince')
    : error === 'gone' ? t('bots:memory.goneSince')
    : error === 'tooLarge' || (tooLarge && !error) ? t('bots:memory.tooLarge', { size: MAX_KB })
    : error === 'failed' ? t('bots:memory.saveFailed') : null;
  return (
    <>
      <Textarea
        id={id}
        data-testid={testId}
        rows={10}
        value={draft}
        aria-label={label}
        aria-describedby={noteId}
        aria-invalid={tooLarge || undefined}
        placeholder={placeholder}
        readOnly={readOnly}
        autoFocus={closable}
        onChange={(e) => state.edit(e.target.value)}
        className="resize-y font-mono text-xs leading-relaxed"
      />
      <div className="flex flex-wrap items-center justify-end gap-2">
        <p id={noteId} className="mr-auto text-xs" style={{ color: 'var(--color-text-tertiary)' }}>
          {hint ?? (changed ? t('bots:memory.changed', { time: changed }) : t('bots:memory.limit', { size: MAX_KB }))}
        </p>
        {!readOnly && (dirty || closable) && (
          <>
            <Button type="button" variant="ghost" size="sm" onClick={state.cancel}>{t('common.cancel')}</Button>
            <Button type="button" size="sm" disabled={!dirty || tooLarge || saving} aria-busy={saving} onClick={state.submit}>
              {t('common.save')}
            </Button>
          </>
        )}
      </div>
      {errorLine && <RowError message={errorLine} />}
    </>
  );
}
