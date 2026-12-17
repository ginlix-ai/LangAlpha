import { PencilLine } from 'lucide-react';
import { useTranslation } from 'react-i18next';
import { DraftMark } from '@/components/ui/draft-mark';
import { draftKeys, useDraftPreview, useWaitingDraft } from '@/lib/composerDrafts';
import { cn } from '@/lib/utils';
import { THREAD_INDENT } from './navRowMarks';

/** Subscribe here so editing the first line never redraws the whole workspace. */
export function NewThreadDraftRow({ workspaceId, current, onNewThread, empty }: {
  workspaceId: string;
  current: boolean;
  onNewThread?: (workspaceId: string) => void;
  empty: boolean;
}) {
  const { t } = useTranslation();
  const { editing, preview } = useDraftPreview(onNewThread ? draftKeys.newThread(workspaceId) : null);
  // An incoming Dashboard send uses the new-thread route without opening this draft.
  const active = current && editing;
  if (!onNewThread || preview === null) {
    return empty ? (
      <div className="text-xs px-2 py-1" style={{ paddingLeft: 34, color: 'var(--color-icon-muted)' }}>
        {t('nav.noConversations')}
      </div>
    ) : null;
  }
  return (
    <button
      type="button"
      aria-current={active ? 'page' : undefined}
      data-nav-key="new-draft"
      className={cn('nav-panel-row group relative', active && 'nav-panel-row-active')}
      style={{ paddingLeft: THREAD_INDENT }}
      onClick={() => onNewThread(workspaceId)}
    >
      <span
        className={cn('text-sm truncate', active && 'rail-prompt')}
        style={{ color: active ? 'var(--color-text-primary)' : 'var(--color-text-secondary)' }}
      >
        <DraftMark prefix />{' '}{preview || t('nav.newThread')}
      </span>
    </button>
  );
}

/** The start of a thread's unsent draft, under its facts in the hover card. */
export function ThreadDraftLine({ tid }: { tid: string }) {
  const draft = useWaitingDraft(draftKeys.thread(tid));
  if (!draft) return null;
  return (
    <div
      className="mt-2 flex gap-1.5 border-t pt-2 text-xs leading-snug"
      style={{ borderColor: 'var(--color-border-muted)', color: 'var(--color-text-secondary)' }}
    >
      <PencilLine className="mt-[2px] h-[11px] w-[11px] shrink-0" strokeWidth={2.2} style={{ color: 'var(--color-accent-primary)' }} aria-hidden />
      <span className="line-clamp-2 break-words">{draft}</span>
    </div>
  );
}
