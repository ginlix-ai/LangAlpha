import { useEffect, type KeyboardEvent } from 'react';
import { useTranslation } from 'react-i18next';
import { ChevronDown, ChevronUp, Search, X } from 'lucide-react';
import { MAX_SEARCH_CHARS } from '@/api/search';
import { Loader } from '@/components/ui/loader';
import { useDebouncedValue } from '@/lib/useDebouncedValue';
import { isImeComposing } from '@/lib/ime';
import { focusWithoutRing } from '@/lib/inputModality';
import { writerName } from '@/lib/sharedThreads';
import type { ThreadFind } from './useThreadFind';

/** How long an answer may take before the bar shows it is waiting. */
const BUSY_AFTER_MS = 200;

const BUTTON = 'tap-target grid size-7 shrink-0 place-items-center rounded-md text-(--color-text-secondary) transition-colors hover:bg-(--color-border-muted) disabled:opacity-40 disabled:hover:bg-transparent';

/**
 * The thread's find bar, a row over the transcript rather than a card on it,
 * so nothing it finds sits under it. Enter goes back through the matches, as
 * a chat is read from its end, and Shift+Enter forward; the arrows do both.
 */
export function FindBar({ find, agentName }: { find: ThreadFind; agentName: string }) {
  const { t } = useTranslation();
  const { inputRef, takesFocus, text, step, close, count, at, here, corrected, trouble } = find;
  const busy = useDebouncedValue(find.busy, BUSY_AFTER_MS) && find.busy;
  // Once, as the bar opens: a find cleared to nothing is still in the field.
  useEffect(() => {
    if (takesFocus) focusWithoutRing(inputRef.current, { preventScroll: true });
  }, []); // eslint-disable-line react-hooks/exhaustive-deps

  const onKeyDown = (e: KeyboardEvent) => {
    if (isImeComposing(e)) return;
    if (e.key === 'Enter' || e.key === 'ArrowUp' || e.key === 'ArrowDown') {
      e.preventDefault();
      step(e.key === 'ArrowDown' || (e.key === 'Enter' && e.shiftKey) ? 1 : -1);
    }
  };
  const total = find.more ? `${count}+` : String(count);
  const position = at > 0 ? t('chatView:find.position', { at, total, count }) : t('chatView:find.total', { total, count });
  const speaker = here && (here.side === 'user' ? writerName(here.author, t) : agentName);
  const said = busy
    ? ''
    : trouble
      ? t(`chatView:find.${trouble}`)
      : here
        ? `${t('chatView:find.announce', { at, total, count })} ${speaker}: ${here.said}`
        : '';
  return (
    <div
      role="search"
      aria-label={t('chatView:find.label')}
      className="shrink-0 border-b px-3 py-1.5 md:px-4"
      style={{ borderColor: 'var(--color-border-muted)' }}
      onKeyDown={(e) => {
        if (e.key !== 'Escape' || isImeComposing(e)) return;
        // Escape elsewhere in the chat stops a turn; here it only closes the bar.
        e.preventDefault();
        e.stopPropagation();
        close();
      }}
      data-testid="find-bar"
    >
      <div className="mx-auto flex w-full max-w-3xl items-center gap-1">
        <Search aria-hidden className="size-4 shrink-0 text-(--color-icon-muted)" />
        <input
          ref={inputRef}
          type="text"
          enterKeyHint="search"
          autoComplete="off"
          autoCorrect="off"
          spellCheck={false}
          value={text}
          maxLength={MAX_SEARCH_CHARS}
          placeholder={t('chatView:find.label')}
          aria-label={t('chatView:find.label')}
          className="owns-its-edge min-w-0 flex-1 bg-transparent px-1.5 py-1 text-base text-(--color-text-primary) outline-none placeholder:text-(--color-text-tertiary) md:text-sm"
          onChange={(e) => find.onText(e.target.value)}
          onKeyDown={onKeyDown}
        />
        <span className="flex shrink-0 items-center gap-2 px-1 text-xs tabular-nums text-(--color-text-tertiary)" data-testid="find-count">
          {busy && <Loader size={13} label={t('chatView:find.busy')} />}
          {trouble ? (
            <>
              <span>{t(`chatView:find.${trouble}`)}</span>
              {(trouble === 'search' || trouble === 'failed') && (
                <button type="button" className="tap-target font-medium text-(--color-text-primary) underline-offset-2 hover:underline" onClick={find.again}>
                  {t('common.retry')}
                </button>
              )}
            </>
          ) : (
            count > 0 && text.trim() !== '' && <span>{position}</span>
          )}
        </span>
        <button type="button" className={BUTTON} disabled={count === 0} onClick={() => step(-1)} title={t('chatView:find.previous')} aria-label={t('chatView:find.previous')}>
          <ChevronUp className="size-4" />
        </button>
        <button type="button" className={BUTTON} disabled={count === 0} onClick={() => step(1)} title={t('chatView:find.next')} aria-label={t('chatView:find.next')}>
          <ChevronDown className="size-4" />
        </button>
        <button type="button" className={BUTTON} onClick={() => close()} title={t('chatView:find.close')} aria-label={t('chatView:find.close')}>
          <X className="size-4" />
        </button>
      </div>
      {corrected && (
        <p className="mx-auto w-full max-w-3xl pb-0.5 pl-7 text-xs text-(--color-text-tertiary)">
          {t('chatView:find.corrected', { query: text.trim(), corrected })}
        </p>
      )}
      <div aria-live="polite" className="sr-only" data-testid="find-said">{said}</div>
    </div>
  );
}

/** How long a jump may take before the transcript says it is on its way. */
const JUMP_SLOW_MS = 400;

/** Says that a jump from outside the bar is still reading its way back. */
export function JumpLoading({ going }: { going: boolean }) {
  const { t } = useTranslation();
  const slow = useDebouncedValue(going, JUMP_SLOW_MS) && going;
  if (!slow) return null;
  return (
    <div className="pointer-events-none absolute inset-x-0 top-3 z-10 flex justify-center">
      <span
        className="flex items-center gap-2 rounded-full border px-3 py-1.5 text-xs"
        style={{ borderColor: 'var(--color-border-muted)', backgroundColor: 'var(--color-bg-elevated)', color: 'var(--color-text-secondary)' }}
      >
        <Loader size={13} label={t('chatView:find.busy')} />
        <span aria-hidden>{t('chatView:find.going')}</span>
      </span>
    </div>
  );
}
