/**
 * One bot's settings page, opened from its chat's header and from its row in
 * the sidebar. Each row saves on its own, at once, and puts the old value
 * back if the server refuses it.
 */
import { useId, useState, type KeyboardEvent, type ReactNode } from 'react';
import { useNavigate, useParams } from 'react-router';
import { useQuery, useQueryClient } from '@tanstack/react-query';
import { useTranslation } from 'react-i18next';
import type { TFunction } from 'i18next';
import { ArrowLeft } from 'lucide-react';
import { Button } from '@/components/ui/button';
import { Input } from '@/components/ui/input';
import { Textarea } from '@/components/ui/textarea';
import { ToggleSwitch } from '@/components/ui/switch';
import { RadioChoice } from '@/components/ui/choice';
import ConfirmDialog from '@/components/ui/confirm-dialog';
import PageLoading from '@/components/PageLoading/PageLoading';
import { usePageTabTitle } from '@/components/PageTabs/usePageTabTitle';
import { botRefusal } from '@/api/botRefusal';
import { apiErrorDetailMessage, apiErrorObject } from '@/api/errors';
import { useBot, useBotConversation, useDeleteBot, useUpdateBot } from '@/hooks/useBots';
import { useWorkspace } from '@/hooks/useWorkspace';
import {
  BOT_DESCRIPTION_MAX, BOT_NAME_MAX, isValidBotHandle, keepsDescription,
} from '@/lib/bots';
import { patchThreadTuning } from '@/lib/threadListCache';
import type { Thread } from '@/types/api';
import type { Bot, BotPatch } from '@/types/bots';
import { SettingRow, SettingsCardBody, SettingsGroup } from '@/pages/Settings/components/SettingsLayout';
import { BotAvatar } from '@/pages/ChatAgent/components/bots/BotAvatar';
import { HandleInput, HandleNote } from '@/pages/ChatAgent/components/bots/botFields';
import {
  BOT_REPLY_STYLES, BOT_WORK_STYLES, botReplyStyle, botWorkStyle, type BotStyleChoice,
} from '@/pages/ChatAgent/components/bots/botStyles';
import { BotModelMenu } from '@/pages/ChatAgent/components/bots/BotPickers';
import { useThreadFieldSave } from '@/pages/ChatAgent/hooks/useThreadFieldSave';
import { threadDetailQuery } from '@/pages/ChatAgent/utils/threadQueries';
import { BotWorkspaceSelect } from '@/pages/ChatAgent/components/bots/BotWorkspaceSelect';
import { botChatPath } from '@/pages/ChatAgent/utils/chatRoutes';
import '@/pages/Settings/Settings.css';
import { BotSeatsRow } from './BotSeatsRow';

export default function BotSettings() {
  const { botId = '' } = useParams<{ botId: string }>();
  const { t } = useTranslation();
  // Read again on arrival: a bot that keeps its own description writes it
  // in its chat.
  const { bot, isPending, isError } = useBot(botId, { fresh: true });
  // The tab is named for the bot, as a chat's is for its thread.
  usePageTabTitle(bot?.name);

  let body: ReactNode;
  if (bot) body = <BotSettingsBody key={bot.bot_id} bot={bot} />;
  else if (isPending) body = <PageLoading variant="pane" />;
  else {
    body = (
      <div className="settings-column">
        <header className="settings-head">
          <h1 className="page-head-title">{t(isError ? 'bots:settings.loadFailed' : 'bots:settings.notFound')}</h1>
        </header>
      </div>
    );
  }
  return (
    <div className="settings-page">
      <div className="chrome-drag-strip" aria-hidden="true" />
      <div className="settings-body">
        <div className="settings-scroll">{body}</div>
      </div>
    </div>
  );
}

function BotSettingsBody({ bot }: { bot: Bot }) {
  const { t } = useTranslation();
  const navigate = useNavigate();
  const update = useUpdateBot(bot.bot_id);
  const remove = useDeleteBot();
  const [confirmingDelete, setConfirmingDelete] = useState(false);
  const [rowErrors, setRowErrors] = useState<Readonly<Record<string, string>>>({});
  const setRowError = (row: string, message: string | null) => setRowErrors(({ [row]: _, ...rest }) => (
    message ? { ...rest, [row]: message } : rest
  ));

  /** Saves one row; the list shows the new value at once (useUpdateBot). A
   *  row given `onTaken` says a taken handle itself. Each save is answered
   *  on its own promise: a later save made meanwhile would take over the
   *  mutation's per-call callbacks. Resolves whether it was saved. */
  const save = (row: string, patch: BotPatch, onTaken?: () => void): Promise<boolean> => {
    setRowError(row, null);
    return update.mutateAsync(patch).then(() => true, (err: unknown) => {
      if (botRefusal(err)?.field === 'handle' && onTaken) onTaken();
      else setRowError(row, refusalLine(err, t));
      return false;
    });
  };
  const errorFor = (row: string) => rowErrors[row] ?? null;
  const openChat = () => navigate(botChatPath(bot), { state: { workspaceId: bot.thread_workspace_id } });

  return (
    <div className="settings-column">
      <header className="settings-head">
        {bot.thread_id && <button
          type="button"
          onClick={openChat}
          className="mb-4 inline-flex items-center gap-1.5 text-[0.8125rem] transition-colors hover:text-(--color-text-primary)"
          style={{ color: 'var(--color-text-tertiary)' }}
        >
          <ArrowLeft aria-hidden="true" className="h-3.5 w-3.5" />
          {t('bots:settings.backToChat', { name: bot.name })}
        </button>}
        <div className="flex items-center gap-4">
          <BotAvatar name={bot.name} size={48} />
          <div className="min-w-0">
            <h1 className="page-head-title truncate">{bot.name}</h1>
            <p className="settings-head-def font-mono">@{bot.handle}</p>
          </div>
        </div>
      </header>

      <div className="settings-content">
        <SettingsGroup title={t('bots:settings.about')}>
          <NameRow bot={bot} error={errorFor('name')} onSave={(name) => save('name', { name })} />
          <HandleRow bot={bot} error={errorFor('handle')} onSave={(handle, onTaken) => save('handle', { handle }, onTaken)} />
          <DescriptionRow
            bot={bot}
            error={errorFor('description')}
            // The person's own words: the server turns keeping off with them.
            onSave={(description) => save('description', { description })}
            onKeep={(keeps_description) => void save('description', { settings: { keeps_description } })}
          />
        </SettingsGroup>

        <SettingsGroup title={t('bots:settings.where')}>
          <ReachRow bot={bot} />
          {bot.reach === 'all' && (
            <HandsToRow bot={bot} error={errorFor('workspace')} onSave={(workspace_id) => save('workspace', { workspace_id })} />
          )}
          <BotSeatsRow bot={bot} />
        </SettingsGroup>

        <SettingsGroup title={t('bots:settings.runs')}>
          <ModelRow bot={bot} />
        </SettingsGroup>

        <SettingsGroup title={t('bots:settings.experiments')} description={t('bots:settings.experimentsDesc')}>
          {/* Only a bot working across workspaces has a thread to hand work to. */}
          {bot.reach === 'all' && <StyleRow
            label={t('bots:settings.workStyle.label')}
            description={t('bots:settings.workStyle.desc')}
            choices={BOT_WORK_STYLES}
            value={botWorkStyle(bot)}
            error={errorFor('work_style')}
            onSave={(work_style) => save('work_style', { settings: { work_style } })}
          />}
          <StyleRow
            label={t('bots:settings.replyStyle.label')}
            description={t('bots:settings.replyStyle.desc')}
            choices={BOT_REPLY_STYLES}
            value={botReplyStyle(bot)}
            error={errorFor('reply_style')}
            onSave={(reply_style) => save('reply_style', { settings: { reply_style } })}
          />
        </SettingsGroup>

        <SettingsGroup>
          <SettingRow label={t('bots:settings.delete')} description={t('bots:settings.deleteDesc')}>
            <Button type="button" variant="outline" size="sm" onClick={() => setConfirmingDelete(true)} disabled={remove.isPending}>
              {t('bots:settings.delete')}
            </Button>
          </SettingRow>
          {errorFor('delete') && <SettingsCardBody><RowError message={errorFor('delete')!} /></SettingsCardBody>}
        </SettingsGroup>
      </div>

      <ConfirmDialog
        open={confirmingDelete}
        onOpenChange={setConfirmingDelete}
        title={t('bots:settings.deleteTitle', { name: bot.name })}
        message={t('bots:settings.deleteMessage', { name: bot.name })}
        confirmLabel={t('bots:settings.delete')}
        onConfirm={async () => {
          try {
            await remove.mutateAsync(bot);
            navigate('/chat');
          } catch {
            setRowError('delete', t('bots:settings.deleteFailed'));
          }
        }}
      />
    </div>
  );
}

/** What a row says when its save is refused: the server's reason when it
 *  gave one meant for the person (a workspace it cannot take, a model it
 *  cannot run, a description it needs), else the plain line. */
function refusalLine(err: unknown, t: TFunction): string {
  const refusal = botRefusal(err);
  const reason = (refusal && 'message' in refusal ? refusal.message : null)
    ?? (apiErrorObject(err) ? apiErrorDetailMessage(err, t) : null);
  return reason ? `${reason} ${t('bots:settings.valueBack')}` : t('bots:settings.saveFailed');
}

function RowError({ message }: { message: string }) {
  return <p role="alert" className="mt-1 text-xs" style={{ color: 'var(--color-loss)' }}>{message}</p>;
}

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
      if (e.key === 'Enter') { e.preventDefault(); commitDraft(); }
      if (e.key === 'Escape') { setDraft(saved); onEscape?.(); }
    },
  };
  return { draft, setDraft, dirty: draft !== saved, fieldProps };
}

function NameRow({ bot, error, onSave }: { bot: Bot; error: string | null; onSave: (name: string) => void }) {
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

function HandleRow({ bot, error, onSave }: {
  bot: Bot;
  error: string | null;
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
    <SettingRow label={t('bots:fields.handle')} description={t('bots:settings.handleDesc')} htmlFor={id} wide>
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

function DescriptionRow({ bot, error, onSave, onKeep }: {
  bot: Bot;
  error: string | null;
  /** Resolves whether it was saved. */
  onSave: (description: string) => Promise<boolean>;
  onKeep: (keeps: boolean) => void;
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
  const keeps = keepsDescription(bot);
  const empty = !bot.description.trim();
  return (
    <>
      <SettingRow
        label={t('bots:fields.description')}
        description={keeps ? t('bots:settings.descriptionKept', { name: bot.name }) : t('bots:settings.descriptionDesc')}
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
        <div className="flex items-start gap-3 pt-1">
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
        </div>
        {error && <RowError message={error} />}
      </SettingsCardBody>
    </>
  );
}

/** Where it works, fixed at creation: all workspaces, or the one it lives in. */
function ReachRow({ bot }: { bot: Bot }) {
  const { t } = useTranslation();
  const { data: workspace } = useWorkspace(bot.reach === 'workspace' ? bot.workspace_id : null);
  let where = t('bots:settings.reachAll');
  if (bot.reach === 'workspace') {
    where = workspace?.name ? t('bots:settings.reachIn', { workspace: workspace.name }) : t('bots:settings.reachWorkspace');
  }
  return (
    <SettingRow label={t('bots:settings.reach')} description={t('bots:settings.reachDesc')}>
      <span className="text-[0.8125rem]" style={{ color: 'var(--color-text-secondary)' }}>{where}</span>
    </SettingRow>
  );
}

/**
 * Its conversation's model and effort; null follows the person's default.
 * Saved on that thread as its composer saves them (`useThreadFieldSave`), and
 * read from the thread's own row once it lands, which a save moves first and
 * puts back if refused, so this row and the composer always agree.
 */
function ModelRow({ bot }: { bot: Bot }) {
  const { t } = useTranslation();
  const queryClient = useQueryClient();
  const noteId = useId();
  const labelId = useId();
  const id = useId();
  const [error, setError] = useState<string | null>(null);
  const threadId = bot.thread_id;
  const conversation = useBotConversation(threadId);
  const { data: thread } = useQuery({
    ...threadDetailQuery(threadId ?? ''),
    enabled: !!threadId,
    placeholderData: conversation,
  });
  const fieldSave = {
    threadId,
    failedMessage: null,
    onFailed: (_save: unknown, err: unknown) => setError(refusalLine(err, t)),
    // The conversation's row in the lists moves too (`patchThreadTuning`).
    onSaved: (saved: Thread) => patchThreadTuning(queryClient, saved),
  };
  const saveModel = useThreadFieldSave({ ...fieldSave, field: 'llm_model' });
  const saveEffort = useThreadFieldSave({ ...fieldSave, field: 'reasoning_effort' });
  const inHome = bot.reach === 'all';
  const value = { model: thread?.llm_model ?? null, effort: thread?.reasoning_effort ?? null };
  return (
    <SettingRow
      label={t('bots:model.label')}
      labelId={labelId}
      description={<span id={noteId}>{t(inHome ? 'bots:model.settingsDesc' : 'bots:model.settingsDescInWorkspace')}</span>}
      wide
    >
      <BotModelMenu
        id={id}
        labelledBy={`${labelId} ${id}`}
        value={value}
        inHome={inHome}
        describedBy={noteId}
        invalid={!!error}
        onChange={(next) => {
          if (!threadId) return;
          setError(null);
          if (next.model !== value.model) void saveModel({ threadId, value: next.model, before: value.model });
          if (next.effort !== value.effort) void saveEffort({ threadId, value: next.effort, before: value.effort });
        }}
      />
      {error && <RowError message={error} />}
    </SettingRow>
  );
}

function HandsToRow({ bot, error, onSave }: { bot: Bot; error: string | null; onSave: (workspaceId: string | null) => void }) {
  const { t } = useTranslation();
  const id = useId();
  return (
    <SettingRow label={t('bots:settings.handsTo')} description={t('bots:settings.handsToDesc')} htmlFor={id} wide>
      <BotWorkspaceSelect
        id={id}
        value={bot.workspace_id}
        onChange={onSave}
        noneLabel={t('bots:settings.handsToAny')}
        missingLabel={t('bots:settings.handsToCurrent')}
      />
      {error && <RowError message={error} />}
    </SettingRow>
  );
}

function StyleRow<T extends string>({ label, description, choices, value, error, onSave }: {
  label: string;
  description: string;
  choices: readonly BotStyleChoice<T>[];
  value: T;
  error: string | null;
  onSave: (style: T) => void;
}) {
  const { t } = useTranslation();
  const labelId = useId();
  const name = useId();
  return (
    <>
      <SettingRow label={label} description={description} labelId={labelId} />
      <SettingsCardBody className="pb-3">
        <div role="radiogroup" aria-labelledby={labelId} className="flex flex-col gap-1">
          {choices.map((choice) => (
            <RadioChoice
              key={choice.value}
              name={name}
              value={choice.value}
              checked={value === choice.value}
              onSelect={(next) => { if (next !== value) onSave(next as T); }}
              className="items-start gap-2.5 rounded-md px-2 py-1.5 hover:bg-(--color-bg-hover)"
              markClassName="mt-0.5"
            >
              <span className="flex flex-col">
                <span className="text-[0.8125rem] font-medium" style={{ color: 'var(--color-text-primary)' }}>{t(choice.label)}</span>
                <span className="text-xs" style={{ color: 'var(--color-text-tertiary)' }}>{t(choice.desc)}</span>
              </span>
            </RadioChoice>
          ))}
        </div>
        {error && <RowError message={error} />}
      </SettingsCardBody>
    </>
  );
}
