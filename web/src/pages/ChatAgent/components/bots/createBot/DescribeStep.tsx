/**
 * The New bot dialog's first step: what the bot should do, or "Not sure yet",
 * which goes on with no description and lets the bot work it out. For a bot
 * made in a shared workspace there is no "Not sure yet": its description is
 * its editors' to write.
 */
import { useId, type ReactNode } from 'react';
import { useTranslation } from 'react-i18next';
import { ArrowRight } from 'lucide-react';
import { choiceEdge } from '@/components/ui/choice-edge';
import { Button } from '@/components/ui/button';
import { Textarea } from '@/components/ui/textarea';
import { Loader } from '@/components/ui/loader';
import { cn } from '@/lib/utils';
import { isImeComposing } from '@/lib/ime';
import { BOT_DESCRIPTION_MAX } from '@/lib/bots';
import { DialogFooter } from '@/components/ui/dialog';
import { FIELD_LABEL } from './layout';
import type { BotPreset } from './presets';

export function DescribeStep({
  description, onDescription, presets, preset, onPreset, asking, onContinue, onNotSure, onCancel, owner, sharedWith,
}: {
  /** Where it lives, above everything, for someone who may make a workspace bot. */
  owner?: ReactNode;
  /** The shared workspace a workspace bot is made in; null for the person's own. */
  sharedWith?: string | null;
  description: string;
  onDescription: (description: string) => void;
  /** Starting points that fill the fields; `preset` is the one last picked. */
  presets: readonly BotPreset[];
  preset: string | null;
  onPreset: (preset: BotPreset) => void;
  /** The first names being asked for, and for which path. */
  asking: 'described' | 'learns' | null;
  onContinue: () => void;
  onNotSure: () => void;
  onCancel: () => void;
}) {
  const { t } = useTranslation();
  const ids = { description: useId(), learnNote: useId(), presets: useId() };
  return (
    <form
      className="flex flex-col gap-2"
      onSubmit={(e) => { e.preventDefault(); onContinue(); }}
    >
      {owner}
      {presets.length > 0 && (
        <div className="mb-2 flex flex-col gap-2">
          <span id={ids.presets} className={FIELD_LABEL} style={{ color: 'var(--color-text-primary)' }}>
            {t('bots:create.presetsLabel')}
          </span>
          <div role="group" aria-labelledby={ids.presets} className="flex flex-wrap gap-1.5">
            {presets.map((p) => {
              const on = preset === p.id;
              return (
                <button
                  key={p.id}
                  type="button"
                  aria-pressed={on}
                  disabled={!!asking}
                  onClick={() => onPreset(p)}
                  className={cn(
                    'press tap-target rounded-full border px-3 py-1 text-[0.8125rem] font-medium transition-colors disabled:cursor-not-allowed disabled:opacity-50',
                    choiceEdge(on, { disabled: !!asking }),
                  )}
                  style={{ color: on ? 'var(--color-text-primary)' : 'var(--color-text-secondary)' }}
                >
                  {p.label}
                </button>
              );
            })}
          </div>
        </div>
      )}
      <label htmlFor={ids.description} className={FIELD_LABEL} style={{ color: 'var(--color-text-primary)' }}>
        {sharedWith ? t('bots:create.sharedWhatLabel', { workspace: sharedWith }) : t('bots:create.whatLabel')}
      </label>
      <Textarea
        id={ids.description}
        autoFocus
        rows={4}
        value={description}
        maxLength={BOT_DESCRIPTION_MAX}
        placeholder={t('bots:create.whatPlaceholder')}
        disabled={!!asking}
        onChange={(e) => onDescription(e.target.value)}
        onKeyDown={(e) => {
          if (isImeComposing(e)) return;
          if (e.key === 'Enter' && (e.metaKey || e.ctrlKey)) {
            e.preventDefault();
            onContinue();
          }
        }}
        className="resize-y text-sm leading-relaxed"
      />
      <p className="text-xs" style={{ color: 'var(--color-text-tertiary)' }} aria-live="polite">
        {asking === 'described' ? (
          <span className="inline-flex items-center gap-1.5">
            <Loader size={12} className="text-(--color-accent-primary)" />
            {t('bots:create.suggesting')}
          </span>
        ) : t(sharedWith ? 'bots:create.sharedWhatHint' : 'bots:create.whatHint')}
      </p>
      {!sharedWith && <button
        type="button"
        onClick={onNotSure}
        disabled={!!asking}
        aria-describedby={ids.learnNote}
        className={cn(
          'press group mt-2 flex items-center gap-3 rounded-lg border px-3 py-2.5 text-left transition-colors disabled:cursor-not-allowed disabled:opacity-50',
          choiceEdge(false, { disabled: !!asking }),
        )}
      >
        <span className="flex min-w-0 flex-1 flex-col gap-0.5">
          <span className="text-[0.8125rem] font-medium" style={{ color: 'var(--color-text-primary)' }}>
            {t('bots:create.learnChoice')}
          </span>
          <span id={ids.learnNote} className="text-xs leading-relaxed" style={{ color: 'var(--color-text-tertiary)' }}>
            {t('bots:create.learnNote')}
          </span>
        </span>
        <ArrowRight
          aria-hidden="true"
          className="h-4 w-4 shrink-0 transition-transform group-hover:translate-x-0.5"
          style={{ color: 'var(--color-text-tertiary)' }}
        />
      </button>}
      <DialogFooter>
        <Button type="button" variant="ghost" onClick={onCancel} disabled={!!asking}>
          {t('common.cancel')}
        </Button>
        <Button type="submit" disabled={!description.trim() || !!asking} aria-busy={asking === 'described'}>
          {t('bots:create.continue')}
        </Button>
      </DialogFooter>
    </form>
  );
}
