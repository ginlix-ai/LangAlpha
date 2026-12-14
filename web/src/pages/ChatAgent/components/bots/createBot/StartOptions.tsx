/**
 * How a new bot starts, as a short summary that Customize opens into a form:
 * how it works (across workspaces only), where it hands work, and how it
 * replies. Where it works and its model have controls of their own above.
 */
import { useId, type ReactNode } from 'react';
import { useTranslation } from 'react-i18next';
import { ChevronDown } from 'lucide-react';
import { Select } from '@/components/ui/select';
import { Disclosure } from '@/components/ui/Disclosure';
import { useWorkspace } from '@/hooks/useWorkspace';
import { cn } from '@/lib/utils';
import type { BotReplyStyle, BotWorkStyle } from '@/types/bots';
import { BOT_REPLY_STYLES, BOT_WORK_STYLES } from '../botStyles';
import { BotWorkspaceSelect } from '../BotWorkspaceSelect';
import type { BotSetup } from './draft';
import { FIELD_LABEL, QUIET_CONTROL } from './layout';

export function StartOptions({ look, onChange, customizing, onCustomizing }: {
  look: BotSetup;
  onChange: (patch: Partial<BotSetup>) => void;
  /** Customize is open. Held by the form, so it stays as it was across a
   *  visit back to the description. */
  customizing: boolean;
  onCustomizing: (open: boolean) => void;
}) {
  const { t } = useTranslation();
  const optionsId = useId();
  return (
    <div className="flex flex-col border-t pt-3" style={{ borderColor: 'var(--color-border-muted)' }}>
      <div className="flex items-start gap-3">
        <p className="min-w-0 flex-1 text-xs leading-relaxed" style={{ color: 'var(--color-text-tertiary)' }}>
          {t(customizing ? 'bots:create.optionsIntro' : 'bots:create.startsIntro')}
        </p>
        <button
          type="button"
          aria-expanded={customizing}
          aria-controls={optionsId}
          onClick={() => onCustomizing(!customizing)}
          className={cn(QUIET_CONTROL, '-my-0.5 gap-1')}
          style={{ color: 'var(--color-text-secondary)' }}
        >
          {t('bots:create.customize')}
          <ChevronDown aria-hidden="true" className={cn('h-3.5 w-3.5 transition-transform', customizing && 'rotate-180')} />
        </button>
      </div>
      <Disclosure open={!customizing}>
        <StartsSummary {...look} />
      </Disclosure>
      <Disclosure open={customizing} id={optionsId}>
        <StartsForm look={look} onChange={onChange} />
      </Disclosure>
    </div>
  );
}

/** How the bot works, in a line each, reflecting whatever was customized. */
function StartsSummary({ livesIn, handsTo, workStyle, replyStyle }: BotSetup) {
  const { t } = useTranslation();
  const { data: handsToWorkspace } = useWorkspace(livesIn ? null : handsTo);
  const handsToName = handsTo ? handsToWorkspace?.name : undefined;
  const lines: string[] = [];
  if (!livesIn) {
    if (workStyle === 'in_chat') {
      lines.push(handsToName ? t('bots:create.startsInChatTo', { workspace: handsToName }) : t('bots:create.startsInChat'));
    }
    else if (workStyle === 'auto') {
      lines.push(handsToName ? t('bots:create.startsAutoTo', { workspace: handsToName }) : t('bots:create.startsAuto'));
    } else {
      lines.push(handsToName ? t('bots:create.startsHandsTo', { workspace: handsToName }) : t('bots:create.startsHandsToAny'));
    }
  }
  lines.push(replyStyle === 'one_answer' ? t('bots:create.startsOneAnswer') : t('bots:create.startsReplies'));
  return (
    <ul className="flex flex-col gap-0.5 pt-1.5 text-[0.8125rem]" style={{ color: 'var(--color-text-secondary)' }}>
      {lines.map((line) => (
        <li key={line} className="flex items-baseline gap-2">
          <span aria-hidden="true" style={{ color: 'var(--color-text-tertiary)' }}>·</span>
          <span>{line}</span>
        </li>
      ))}
    </ul>
  );
}

/** Customize: the summary's lines as a short form. */
function StartsForm({ look, onChange }: { look: BotSetup; onChange: (patch: Partial<BotSetup>) => void }) {
  const { t } = useTranslation();
  const ids = {
    work: useId(), workNote: useId(), handsTo: useId(), replies: useId(), repliesNote: useId(),
  };
  const across = !look.livesIn;
  const workDesc = BOT_WORK_STYLES.find((c) => c.value === look.workStyle)?.desc;
  const replyDesc = BOT_REPLY_STYLES.find((c) => c.value === look.replyStyle)?.desc;
  return (
    <div className="flex flex-col gap-3 pt-3">
      {across && (
        <OptionRow label={t('bots:settings.workStyle.label')} htmlFor={ids.work} noteId={ids.workNote} note={workDesc && t(workDesc)}>
          <Select
            id={ids.work}
            value={look.workStyle}
            aria-describedby={ids.workNote}
            onChange={(e) => onChange({ workStyle: e.target.value as BotWorkStyle })}
          >
            {BOT_WORK_STYLES.map((c) => <option key={c.value} value={c.value}>{t(c.label)}</option>)}
          </Select>
        </OptionRow>
      )}
      {across && (
        <OptionRow label={t('bots:settings.handsTo')} htmlFor={ids.handsTo}>
          <BotWorkspaceSelect
            id={ids.handsTo}
            value={look.handsTo}
            onChange={(handsTo) => onChange({ handsTo })}
            noneLabel={t('bots:settings.handsToAny')}
            missingLabel={t('bots:settings.handsToCurrent')}
          />
        </OptionRow>
      )}
      <OptionRow label={t('bots:settings.replyStyle.label')} htmlFor={ids.replies} noteId={ids.repliesNote} note={replyDesc && t(replyDesc)}>
        <Select
          id={ids.replies}
          value={look.replyStyle}
          aria-describedby={ids.repliesNote}
          onChange={(e) => onChange({ replyStyle: e.target.value as BotReplyStyle })}
        >
          {BOT_REPLY_STYLES.map((c) => <option key={c.value} value={c.value}>{t(c.label)}</option>)}
        </Select>
      </OptionRow>
    </div>
  );
}

/** One of Customize's rows: its label beside the control on a wide screen,
 *  above it on a phone, and a line under the control. */
function OptionRow({ label, htmlFor, note, noteId, children }: {
  label: string;
  htmlFor: string;
  note?: string;
  noteId?: string;
  children: ReactNode;
}) {
  return (
    <div className="grid grid-cols-1 gap-x-4 gap-y-1.5 sm:grid-cols-[7.5rem_minmax(0,1fr)]">
      <label htmlFor={htmlFor} className={cn(FIELD_LABEL, 'sm:pt-2')} style={{ color: 'var(--color-text-primary)' }}>{label}</label>
      <div className="flex min-w-0 flex-col gap-1">
        {children}
        {note && <p id={noteId} className="text-xs leading-relaxed" style={{ color: 'var(--color-text-tertiary)' }}>{note}</p>}
      </div>
    </div>
  );
}
