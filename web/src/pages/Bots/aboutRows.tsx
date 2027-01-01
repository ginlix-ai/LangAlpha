/**
 * The About rows of a bot's settings: its name, its handle and what it does,
 * each saving on its own. A person's bot and a workspace's use the same rows;
 * a workspace's adds where it lives and who changes it.
 */
import { useId, useState, type KeyboardEvent } from 'react';
import { useTranslation } from 'react-i18next';
import { Button } from '@/components/ui/button';
import { Input } from '@/components/ui/input';
import { Textarea } from '@/components/ui/textarea';
import { ToggleSwitch } from '@/components/ui/switch';
import { BOT_DESCRIPTION_MAX, BOT_NAME_MAX, isValidBotHandle, keepsDescription } from '@/lib/bots';
import { isImeComposing } from '@/lib/ime';
import type { Bot } from '@/types/bots';
import { SettingRow, SettingsCardBody } from '@/pages/Settings/components/SettingsLayout';
import { HandleInput, HandleNote } from '@/pages/ChatAgent/components/bots/botFields';
import { RowError } from './rowParts';

/**
 * A draft of `saved`, which follows it when it changes. As a one-line field
 * (`fieldProps`) it commits when it loses focus or on Enter, and puts the
 * saved value back on Escape: `commit` returns false when it saved nothing,
 * which puts the saved value back too.
 */
function useCommitField(saved: string, { commit, onEscape }: {
  commit?: (draft: string) => boolean;
  onEscape?: () => void;
} = {}) {
  const [draft, setDraft] = useState(saved);
  const [prevSaved, setPrevSaved] = useState(saved);
  if (saved !== prevSaved) {
    setPrevSaved(saved);
    setDraft(saved);
  }
  const commitDraft = () => {
    if (commit && !commit(draft)) setDraft(saved);
  };
  const fieldProps = {
    value: draft,
    onBlur: commitDraft,
    onKeyDown: (e: KeyboardEvent<HTMLInputElement>) => {
      if (isImeComposing(e)) return;
      if (e.key === 'Enter') { e.preventDefault(); commitDraft(); }
      if (e.key === 'Escape') { setDraft(saved); onEscape?.(); }
    },
  };
  return { draft, setDraft, dirty: draft !== saved, fieldProps };
}

export function NameRow({ bot, error, onSave }: { bot: Bot; error: string | null; onSave: (name: string) => void }) {
  const { t } = useTranslation();
  const id = useId();
  const { setDraft, fieldProps } = useCommitField(bot.name, {
    commit: (draft) => {
      const next = draft.trim();
      if (!next || next === bot.name) return false;
      onSave(next);
      return true;
    },
  });
  return (
    <SettingRow label={t('bots:fields.name')} htmlFor={id} wide>
      <Input
        id={id}
        {...fieldProps}
        maxLength={BOT_NAME_MAX}
        autoComplete="off"
        onChange={(e) => setDraft(e.target.value)}
      />
      {error && <RowError message={error} />}
    </SettingRow>
  );
}

export function HandleRow({ bot, error, description, onSave }: {
  bot: Bot;
  error: string | null;
  /** The row's line; how the person mentions it by default. */
  description?: string;
  onSave: (handle: string, onTaken: () => void) => void;
}) {
  const { t } = useTranslation();
  const id = useId();
  const noteId = useId();
  const [taken, setTaken] = useState<string | null>(null);
  const { draft, setDraft, fieldProps } = useCommitField(bot.handle, {
    commit: (handle) => {
      if (!isValidBotHandle(handle) || handle === bot.handle) return false;
      setTaken(null);
      onSave(handle, () => setTaken(handle));
      return true;
    },
    onEscape: () => setTaken(null),
  });
  const takenText = taken ? t('bots:create.handleTaken', { handle: taken }) : null;
  return (
    <SettingRow label={t('bots:fields.handle')} description={description ?? t('bots:settings.handleDesc')} htmlFor={id} wide>
      {/* One child: the row's control is a flex row, so the note beside the
          field would take half its width. */}
      <div>
        <HandleInput
          id={id}
          {...fieldProps}
          error={takenText}
          describedBy={noteId}
          onChange={(handle) => { setDraft(handle); setTaken(null); }}
        />
        <div className="mt-3 has-[>[hidden]]:mt-0"><HandleNote id={noteId} handle={draft} error={takenText} /></div>
        {error && <RowError message={error} />}
      </div>
    </SettingRow>
  );
}

export function DescriptionRow({ bot, error, description, onSave, onKeep }: {
  bot: Bot;
  error: string | null;
  /** The row's line while the person writes it; what it does for them by default. */
  description?: string;
  /** Resolves whether it was saved. */
  onSave: (description: string) => Promise<boolean>;
  /** Lets the bot keep it up to date; absent, as for a workspace bot, whose
   *  description is always its editors', there is no such switch. */
  onKeep?: (keeps: boolean) => void;
}) {
  const { t } = useTranslation();
  const id = useId();
  const keepsId = useId();
  const keepsNoteId = useId();
  // The person's words, held until their save lands or they cancel, so a
  // refused save leaves them to try again; null follows the saved value
  // (a bot that keeps its own writes it).
  const [held, setHeld] = useState<string | null>(null);
  const draft = held ?? bot.description;
  const dirty = draft !== bot.description;
  const trimmed = draft.trim();
  const submit = () => {
    // Held as sent, so the row reads as saved while the save is out.
    setHeld(trimmed);
    void onSave(trimmed).then((saved) => {
      if (saved) setHeld((h) => (h === trimmed ? null : h));
    });
  };
  const keeps = !!onKeep && keepsDescription(bot);
  const empty = !bot.description.trim();
  return (
    <>
      <SettingRow
        label={t('bots:fields.description')}
        description={keeps ? t('bots:settings.descriptionKept', { name: bot.name }) : description ?? t('bots:settings.descriptionDesc')}
        htmlFor={id}
      />
      <SettingsCardBody className="flex flex-col gap-2 pb-3">
        <Textarea
          id={id}
          rows={4}
          value={draft}
          maxLength={BOT_DESCRIPTION_MAX}
          placeholder={keeps && empty ? t('bots:settings.descriptionEmpty', { name: bot.name }) : undefined}
          onChange={(e) => setHeld(e.target.value)}
          className="resize-y text-sm leading-relaxed"
        />
        {dirty && (
          <div className="flex flex-wrap items-center justify-end gap-2">
            {keeps && (
              <p className="mr-auto text-xs" style={{ color: 'var(--color-text-tertiary)' }}>
                {t('bots:settings.descriptionTakeOver', { name: bot.name })}
              </p>
            )}
            <Button type="button" variant="ghost" size="sm" onClick={() => setHeld(null)}>{t('common.cancel')}</Button>
            <Button type="button" size="sm" disabled={!trimmed} onClick={submit}>{t('common.save')}</Button>
          </div>
        )}
        {onKeep && <div className="flex items-start gap-3 pt-1">
          <div className="min-w-0 flex-1">
            <label htmlFor={keepsId} className="block cursor-pointer text-[0.8125rem] font-medium" style={{ color: 'var(--color-text-primary)' }}>
              {t('bots:settings.keepsLabel', { name: bot.name })}
            </label>
            <p id={keepsNoteId} className="text-xs" style={{ color: 'var(--color-text-tertiary)' }}>
              {t('bots:settings.keepsDesc')}
            </p>
          </div>
          <ToggleSwitch
            id={keepsId}
            className="mt-0.5"
            checked={keeps}
            // With nothing written yet, the bot is the only one who will
            // write it: there is nothing for the person to keep instead.
            disabled={keeps && empty}
            ariaDescribedBy={keepsNoteId}
            onChange={() => onKeep(!keeps)}
          />
        </div>}
        {error && <RowError message={error} />}
      </SettingsCardBody>
    </>
  );
}

/** The shared workspace a workspace bot lives in, with a way to move it for
 *  those who may change it (`onMove`). */
export function WorkspaceRow({ workspace, onMove }: { workspace: string; onMove?: () => void }) {
  const { t } = useTranslation();
  return (
    <SettingRow label={t('bots:shared.workspace')} description={t('bots:shared.workspaceDesc', { workspace })}>
      {onMove && (
        <Button type="button" variant="outline" size="sm" data-testid="workspace-bot-move" onClick={onMove}>
          {t('bots:move.open')}
        </Button>
      )}
    </SettingRow>
  );
}

/** Who may change a workspace bot: its workspace's managers and its maker. */
export function EditorsRow({ workspace }: { workspace: string }) {
  const { t } = useTranslation();
  return <SettingRow label={t('bots:shared.editors')} description={t('bots:shared.editorsDesc', { workspace })} />;
}
