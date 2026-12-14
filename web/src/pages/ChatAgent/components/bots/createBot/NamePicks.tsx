/**
 * The suggested names as chips to pick from, with "New names" and the panel
 * that asks for others in a style or after a note.
 */
import { useId, useRef } from 'react';
import { useTranslation } from 'react-i18next';
import { ArrowUp, ChevronDown, RefreshCw } from 'lucide-react';
import { Input } from '@/components/ui/input';
import { Loader } from '@/components/ui/loader';
import { Disclosure } from '@/components/ui/Disclosure';
import { isImeComposing } from '@/lib/ime';
import { cn } from '@/lib/utils';
import { BOT_NAME_NOTE_MAX, BOT_NAME_STYLES } from './draft';
import type { BotNameStyle, BotNameSuggestion } from '@/types/bots';
import { BotAvatar } from '../BotAvatar';
import { FIELD_LABEL, QUIET_CONTROL } from './layout';
import type { NameSuggestionsApi } from './useNameSuggestions';

export function NamePicks({ names, name, handle, onPick }: {
  names: NameSuggestionsApi;
  /** The name and handle in the fields, which mark the chip they match. */
  name: string;
  handle: string;
  onPick: (s: BotNameSuggestion) => void;
}) {
  const { t } = useTranslation();
  const ids = { picks: useId(), tuning: useId() };
  const tuningToggle = useRef<HTMLButtonElement>(null);
  const { shown, redrawing, redrawn, problem, tuning } = names.state;
  return (
    <div className="flex flex-col gap-2">
      <div className="flex items-center gap-3">
        <span id={ids.picks} className={cn(FIELD_LABEL, 'min-w-0 flex-1')} style={{ color: 'var(--color-text-primary)' }}>
          {t('bots:create.pickName')}
        </span>
        <div className="flex shrink-0 items-center gap-0.5">
          <button
            type="button"
            onClick={() => void names.redraw()}
            disabled={redrawing}
            aria-busy={redrawing}
            className={cn(QUIET_CONTROL, 'gap-1.5 px-1.5 py-1 disabled:cursor-default')}
            style={{ color: 'var(--color-text-secondary)' }}
          >
            {redrawing
              ? <Loader size={12} className="text-(--color-text-tertiary)" />
              : <RefreshCw aria-hidden="true" className="h-3.5 w-3.5" />}
            {t('bots:create.newNames')}
          </button>
          <button
            type="button"
            ref={tuningToggle}
            aria-expanded={tuning}
            aria-controls={ids.tuning}
            aria-label={t('bots:create.nameOptions')}
            title={t('bots:create.nameOptions')}
            onClick={() => names.setTuning(!tuning)}
            className={cn(QUIET_CONTROL, 'p-1')}
            style={{ color: tuning ? 'var(--color-text-primary)' : 'var(--color-text-secondary)' }}
          >
            <ChevronDown aria-hidden="true" className={cn('h-3.5 w-3.5 transition-transform', tuning && 'rotate-180')} />
          </button>
        </div>
      </div>
      {/* One name to a row, so every answer takes the same rows: chips that
          wrapped took one row for short names and three for long ones, and
          the dialog jumped by the difference when a redraw landed. */}
      <div
        role="group"
        aria-labelledby={ids.picks}
        aria-busy={redrawing}
        data-name-picks=""
        className={cn('flex flex-col gap-1.5 transition-opacity', redrawing && 'opacity-50')}
      >
        {shown.map((s, i) => {
          const chosen = s.name === name && s.handle === handle;
          return (
            <button
              key={`${s.handle}-${i}`}
              type="button"
              aria-pressed={chosen}
              // Only the first names take focus: later ones arrive while the
              // person is at the controls that asked for them.
              autoFocus={i === 0 && !redrawn}
              onClick={() => onPick(s)}
              className="press flex w-full min-w-0 items-center gap-2 rounded-lg border py-1.5 pl-2 pr-3 text-left text-[0.8125rem] font-medium transition-colors hover:bg-(--color-bg-hover)"
              style={{
                color: 'var(--color-text-primary)',
                borderColor: chosen ? 'var(--color-text-primary)' : 'var(--color-border-default)',
              }}
            >
              <BotAvatar name={s.name} size={22} filled={chosen} />
              <span className="min-w-0 truncate">{s.name}</span>
              <span className="min-w-0 flex-1 truncate font-mono text-xs font-normal" style={{ color: 'var(--color-text-tertiary)' }}>@{s.handle}</span>
            </button>
          );
        })}
      </div>
      <Disclosure open={tuning} id={ids.tuning}>
        <NameTuning
          style={names.state.style}
          note={names.state.note}
          busy={redrawing}
          onStyle={names.toggleStyle}
          onNote={names.setNote}
          onSend={() => void names.redraw()}
          onClose={() => {
            names.setTuning(false);
            tuningToggle.current?.focus();
          }}
        />
      </Disclosure>
      <p role="status" className="text-xs leading-relaxed empty:hidden" style={{ color: 'var(--color-text-tertiary)' }}>
        {problem === 'ranOut' ? t('bots:create.newNamesRanOut')
          : problem === 'failed' ? t('bots:create.newNamesFailed') : ''}
      </p>
    </div>
  );
}

const STYLE_LABELS: Record<BotNameStyle, string> = {
  person: 'bots:create.styles.person',
  role: 'bots:create.styles.role',
  playful: 'bots:create.styles.playful',
  mythic: 'bots:create.styles.mythic',
};

/**
 * What other names are asked for: a style, which asks at once and stays
 * picked until tapped again, and a note, sent with Enter or its button.
 * Escape in the note shuts the panel, not the dialog.
 */
function NameTuning({ style, note, busy, onStyle, onNote, onSend, onClose }: {
  style: BotNameStyle | null;
  note: string;
  busy: boolean;
  onStyle: (style: BotNameStyle) => void;
  onNote: (note: string) => void;
  onSend: () => void;
  onClose: () => void;
}) {
  const { t } = useTranslation();
  const ids = { styles: useId(), note: useId() };
  const canSend = !!note.trim() && !busy;
  return (
    <div className="flex flex-col gap-2 pt-1">
      <span id={ids.styles} className="sr-only">{t('bots:create.styleLabel')}</span>
      <div role="group" aria-labelledby={ids.styles} className="flex flex-wrap gap-1.5">
        {BOT_NAME_STYLES.map((s) => {
          const on = style === s;
          return (
            <button
              key={s}
              type="button"
              aria-pressed={on}
              onClick={() => onStyle(s)}
              className="press rounded-lg border px-2.5 py-1 text-xs font-medium transition-colors hover:bg-(--color-bg-hover)"
              style={{
                color: on ? 'var(--color-text-primary)' : 'var(--color-text-secondary)',
                borderColor: on ? 'var(--color-text-primary)' : 'var(--color-border-default)',
              }}
            >
              {t(STYLE_LABELS[s])}
            </button>
          );
        })}
      </div>
      <div className="relative" data-name-note="">
        <label htmlFor={ids.note} className="sr-only">{t('bots:create.noteLabel')}</label>
        <Input
          id={ids.note}
          autoFocus
          value={note}
          maxLength={BOT_NAME_NOTE_MAX}
          placeholder={t('bots:create.notePlaceholder')}
          enterKeyHint="send"
          autoComplete="off"
          onChange={(e) => onNote(e.target.value.slice(0, BOT_NAME_NOTE_MAX))}
          onKeyDown={(e) => {
            if (isImeComposing(e)) return;
            if (e.key === 'Enter') {
              // Not the form's submit: Enter here asks for names.
              e.preventDefault();
              if (canSend) onSend();
            } else if (e.key === 'Escape') {
              e.preventDefault();
              onClose();
            }
          }}
          className="pr-9"
        />
        <button
          type="button"
          onClick={onSend}
          disabled={!canSend}
          aria-label={t('bots:create.noteSend')}
          title={t('bots:create.noteSend')}
          className="tap-target absolute right-1.5 top-1/2 flex h-6 w-6 -translate-y-1/2 items-center justify-center rounded-md transition-colors hover:bg-(--color-bg-hover) disabled:cursor-default disabled:opacity-40 disabled:hover:bg-transparent"
          style={{ color: 'var(--color-text-primary)' }}
        >
          <ArrowUp aria-hidden="true" className="h-3.5 w-3.5" />
        </button>
      </div>
    </div>
  );
}
