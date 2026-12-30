/**
 * How a new bot starts, as a short summary whose Customize opens a page of
 * its own in the dialog (``CustomizePage``): how it works (across workspaces
 * only), where it hands work, and how it replies. Where it works and its
 * model have controls of their own above.
 */
import { useEffect, useId, useRef, type ReactNode } from 'react';
import { useTranslation } from 'react-i18next';
import { ChevronRight } from 'lucide-react';
import { Select } from '@/components/ui/select';
import { useWorkspace } from '@/hooks/useWorkspace';
import { cn } from '@/lib/utils';
import { formatList } from '@/lib/format';
import { useLocale } from '@/hooks/useLocale';
import type { TFunction } from 'i18next';
import type { BotOptions, BotReplyStyle, BotTone, BotWorkStyle } from '@/types/bots';
import {
  BOT_TONES, effectiveProfile, profileDesc, profileLabel, profileValue, toolSwitches, toolWordLabel,
} from '@/pages/Bots/botBrief';
import { BOT_REPLY_STYLES, BOT_WORK_STYLES } from '../botStyles';
import { BotWorkspaceSelect } from '../BotWorkspaceSelect';
import type { BotSetup } from './draft';
import { FIELD_LABEL, QUIET_CONTROL } from './layout';
import { SubPage } from './SubPage';

export function StartOptions({ setup, options, onCustomize, focusCustomize, disabled, apart = false }: {
  setup: BotSetup;
  /** It lives in a shared workspace (a workspace bot), so hands work to no
   *  workspace of the person's. */
  apart?: boolean;
  /** What the server lets a bot be set to; its profiles add a Profile line. */
  options: BotOptions | undefined;
  onCustomize: () => void;
  /** Back from Customize's page: its button takes focus again. */
  focusCustomize?: boolean;
  /** Create has taken the setup: it can no longer be edited. */
  disabled?: boolean;
}) {
  const { t } = useTranslation();
  const buttonRef = useRef<HTMLButtonElement>(null);
  useEffect(() => {
    if (focusCustomize) buttonRef.current?.focus();
  }, [focusCustomize]);
  return (
    <div className="flex flex-col border-t pt-3" style={{ borderColor: 'var(--color-border-muted)' }}>
      <div className="flex items-baseline gap-3">
        <p className="min-w-0 flex-1 text-xs leading-relaxed" style={{ color: 'var(--color-text-tertiary)' }}>
          {t('bots:create.startsIntro')}
        </p>
        <button
          ref={buttonRef}
          type="button"
          onClick={onCustomize}
          disabled={disabled}
          className={cn(QUIET_CONTROL, 'gap-0.5')}
          style={{ color: 'var(--color-text-secondary)' }}
        >
          {t('bots:create.customize')}
          <ChevronRight aria-hidden="true" className="h-3.5 w-3.5" />
        </button>
      </div>
      <StartsSummary setup={setup} options={options} apart={apart} />
    </div>
  );
}

/** Customize's page: the summary's lines as a short form, Done keeping
 *  what it shows. */
export function CustomizePage({ setup, options, onChange, onCancel, onDone, apart = false }: {
  setup: BotSetup;
  /** As `StartOptions` takes it. */
  apart?: boolean;
  options: BotOptions | undefined;
  onChange: (patch: Partial<BotSetup>) => void;
  onCancel: () => void;
  onDone: () => void;
}) {
  const { t } = useTranslation();
  return (
    <SubPage title={t('bots:create.customize')} intro={t('bots:create.optionsIntro')} onCancel={onCancel} onDone={onDone}>
      <StartsForm look={setup} options={options} onChange={onChange} apart={apart} />
    </SubPage>
  );
}

/** How the bot works, in a line each, reflecting whatever was customized. */
function StartsSummary({ setup, options, apart }: { setup: BotSetup; options: BotOptions | undefined; apart: boolean }) {
  const { t } = useTranslation();
  const locale = useLocale();
  const { livesIn, handsTo, workStyle, replyStyle } = setup;
  const across = !livesIn && !apart;
  const { data: handsToWorkspace } = useWorkspace(across ? handsTo : null);
  const handsToName = handsTo ? handsToWorkspace?.name : undefined;
  const lines: string[] = [];
  if (across) {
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
  lines.push(...briefLines(setup, options, t, locale));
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

/** The summary's lines for the profile (where there is a choice), a tone
 *  and narrowed tools. */
function briefLines(setup: BotSetup, options: BotOptions | undefined, t: TFunction, locale: string): string[] {
  const lines: string[] = [];
  const profile = effectiveProfile(options, setup.profile);
  if (profile && (options?.profiles.length ?? 0) > 1) {
    lines.push(t('bots:create.startsProfile', { profile: profileLabel(profile.name, t) }));
  }
  if (setup.tone) lines.push(t('bots:create.startsTone', { tone: t(`bots:settings.tone.${setup.tone}`).toLocaleLowerCase() }));
  const words = profile ? toolSwitches(profile, setup.tools).words : [];
  if (words.some((w) => !w.on)) {
    const on = words.filter((w) => w.on).map((w) => toolWordLabel(w.word, t));
    lines.push(on.length
      ? t('bots:create.startsTools', { tools: formatList(on, locale) })
      : t('bots:create.startsNoTools'));
  }
  return lines;
}

/** Customize: the summary's lines as a short form. */
function StartsForm({ look, options, onChange, apart }: {
  look: BotSetup;
  options: BotOptions | undefined;
  onChange: (patch: Partial<BotSetup>) => void;
  apart: boolean;
}) {
  const { t } = useTranslation();
  const ids = {
    work: useId(), workNote: useId(), handsTo: useId(), replies: useId(), repliesNote: useId(),
    profile: useId(), profileNote: useId(), tone: useId(), toneNote: useId(),
  };
  const profile = effectiveProfile(options, look.profile);
  const profiles = options?.profiles ?? [];
  const across = !look.livesIn && !apart;
  const workDesc = BOT_WORK_STYLES.find((c) => c.value === look.workStyle)?.desc;
  const replyDesc = BOT_REPLY_STYLES.find((c) => c.value === look.replyStyle)?.desc;
  return (
    <div className="flex flex-col gap-3">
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
      {profile && profiles.length > 1 && (
        <OptionRow
          label={t('bots:create.profileLabel')}
          htmlFor={ids.profile}
          noteId={ids.profileNote}
          note={profileDesc(profile.name, t) || undefined}
        >
          <Select
            id={ids.profile}
            value={profile.name}
            aria-describedby={ids.profileNote}
            // What is off stays: a word the new profile lacks does nothing there.
            onChange={(e) => onChange({ profile: profileValue(options, e.target.value) })}
          >
            {profiles.map((p) => <option key={p.name} value={p.name}>{profileLabel(p.name, t)}</option>)}
          </Select>
        </OptionRow>
      )}
      <OptionRow
        label={t('bots:create.toneLabel')}
        htmlFor={ids.tone}
        noteId={ids.toneNote}
        note={t(`bots:settings.tone.${look.tone ?? 'default'}Desc`)}
      >
        <Select
          id={ids.tone}
          value={look.tone ?? ''}
          aria-describedby={ids.toneNote}
          onChange={(e) => onChange({ tone: (e.target.value || null) as BotTone | null })}
        >
          <option value="">{t('bots:settings.tone.default')}</option>
          {BOT_TONES.map((tone) => <option key={tone} value={tone}>{t(`bots:settings.tone.${tone}`)}</option>)}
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
