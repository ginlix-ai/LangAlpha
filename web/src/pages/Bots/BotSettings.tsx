/**
 * One bot's settings page, opened from its chat's header and from its row in
 * the sidebar. Each row saves on its own, at once, and puts the old value
 * back if the server refuses it.
 */
import { useEffect, useId, useRef, useState, type ReactNode } from 'react';
import { Navigate, useNavigate, useParams } from 'react-router';
import { useQuery, useQueryClient } from '@tanstack/react-query';
import { useTranslation } from 'react-i18next';
import type { TFunction } from 'i18next';
import { ArrowLeft } from 'lucide-react';
import { Button } from '@/components/ui/button';
import ConfirmDialog from '@/components/ui/confirm-dialog';
import PageLoading from '@/components/PageLoading/PageLoading';
import { usePageTabTitle } from '@/components/PageTabs/usePageTabTitle';
import { botRefusal } from '@/api/botRefusal';
import { useBot, useBotConversation, useBotOptions, useDeleteBot, useUpdateBot } from '@/hooks/useBots';
import { useOpenWorkspaceBotChat } from '@/hooks/useWorkspaceBots';
import { useWorkspace } from '@/hooks/useWorkspace';
import { patchThreadTuning } from '@/lib/threadListCache';
import type { Thread } from '@/types/api';
import type { Bot, BotPatch } from '@/types/bots';
import { SettingRow, SettingsCardBody, SettingsGroup } from '@/pages/Settings/components/SettingsLayout';
import { BotAvatar } from '@/pages/ChatAgent/components/bots/BotAvatar';
import {
  BOT_REPLY_STYLES, BOT_WORK_STYLES, botReplyStyle, botWorkStyle, type BotStyleChoice,
} from '@/pages/ChatAgent/components/bots/botStyles';
import { BotModelMenu } from '@/pages/ChatAgent/components/bots/BotPickers';
import { useThreadFieldSave } from '@/pages/ChatAgent/hooks/useThreadFieldSave';
import { threadDetailQuery } from '@/pages/ChatAgent/utils/threadQueries';
import { BotWorkspaceSelect } from '@/pages/ChatAgent/components/bots/BotWorkspaceSelect';
import { botChatPath, botSettingsPathOf } from '@/pages/ChatAgent/utils/chatRoutes';
import '@/pages/Settings/Settings.css';
import { BotSeatsRow } from './BotSeatsRow';
import { ChoiceRow, RowError, refusalLine, type Choice } from './rowParts';
import { BriefGroup, ToolsGroup } from './BotBriefGroups';
import { LookGroup } from './BotLookGroup';
import { DescriptionRow, HandleRow, NameRow } from './aboutRows';
import { BotMemoryGroup } from './BotMemoryGroup';

export default function BotSettings() {
  const { botId = '' } = useParams<{ botId: string }>();
  const { t } = useTranslation();
  // Read again on arrival: a bot that keeps its own description writes it
  // in its chat.
  const { bot, isPending, isError } = useBot(botId, { fresh: true });
  // The tab is named for the bot, as a chat's is for its thread.
  usePageTabTitle(bot?.name);

  // A workspace's bot has a settings page of its own, for
  // those who may change it; anyone else is sent to their chat with it,
  // made on the way where they have none yet.
  const sharedPath = bot?.shared ? botSettingsPathOf(bot) : null;
  if (sharedPath) return <Navigate to={sharedPath} replace />;
  if (bot?.shared && bot.thread_id) {
    return <Navigate to={botChatPath(bot)} replace state={{ workspaceId: bot.thread_workspace_id }} />;
  }

  let body: ReactNode;
  if (bot && !bot.shared) body = <BotSettingsBody key={bot.bot_id} bot={bot} />;
  else if (bot?.shared) body = <SharedBotChatOnTheWay botId={bot.bot_id} />;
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

/**
 * A workspace bot's page for someone who may only talk to it, with no chat yet:
 * asks for their chat once, and the bots list taking it sends them there.
 */
function SharedBotChatOnTheWay({ botId }: { botId: string }) {
  const { t } = useTranslation();
  const { mutate, isError } = useOpenWorkspaceBotChat();
  const asked = useRef<string | null>(null);
  useEffect(() => {
    if (asked.current === botId) return;
    asked.current = botId;
    mutate(botId);
  }, [botId, mutate]);
  if (!isError) return <PageLoading variant="pane" />;
  return (
    <div className="settings-column">
      <header className="settings-head">
        <h1 className="page-head-title">{t('bots:settings.loadFailed')}</h1>
      </header>
    </div>
  );
}

function BotSettingsBody({ bot }: { bot: Bot }) {
  const { t } = useTranslation();
  const navigate = useNavigate();
  const update = useUpdateBot(bot.bot_id);
  const remove = useDeleteBot();
  const { data: options } = useBotOptions();
  const [confirmingDelete, setConfirmingDelete] = useState(false);
  const [rowErrors, setRowErrors] = useState<Readonly<Record<string, string>>>({});
  const setRowError = (row: string, message: string | null) => setRowErrors(({ [row]: _, ...rest }) => (
    message ? { ...rest, [row]: message } : rest
  ));

  /** Saves one row; the list shows the new value at once (useUpdateBot). A
   *  row given `onTaken` says a taken handle itself. Each save is answered
   *  on its own promise: a later save made meanwhile would take over the
   *  mutation's per-call callbacks, and only the latest save of a row may
   *  leave its error. Resolves whether it was saved. */
  const latest = useRef<Record<string, number>>({});
  const save = (row: string, patch: BotPatch, onTaken?: () => void): Promise<boolean> => {
    setRowError(row, null);
    const mine = (latest.current[row] ?? 0) + 1;
    latest.current[row] = mine;
    return update.mutateAsync(patch).then(() => true, (err: unknown) => {
      // An older save's refusal says nothing of a row a newer save took over.
      if (latest.current[row] !== mine) return false;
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
          <BotAvatar name={bot.name} size={64} look={bot.settings.avatar} />
          <div className="min-w-0">
            <h1 className="page-head-title truncate">{bot.name}</h1>
            <p className="settings-head-def font-mono">@{bot.handle}</p>
          </div>
        </div>
      </header>

      <div className="settings-content">
        <LookGroup bot={bot} options={options} save={save} errorFor={errorFor} />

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

        <BriefGroup bot={bot} options={options} save={save} errorFor={errorFor} />

        <ToolsGroup bot={bot} options={options} save={save} errorFor={errorFor} />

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
          {bot.reach === 'all' && <ChoiceRow
            label={t('bots:settings.workStyle.label')}
            description={t('bots:settings.workStyle.desc')}
            choices={styleChoices(BOT_WORK_STYLES, t)}
            value={botWorkStyle(bot)}
            error={errorFor('work_style')}
            onSave={(work_style) => save('work_style', { settings: { work_style } })}
          />}
          <ChoiceRow
            label={t('bots:settings.replyStyle.label')}
            description={t('bots:settings.replyStyle.desc')}
            choices={styleChoices(BOT_REPLY_STYLES, t)}
            value={botReplyStyle(bot)}
            error={errorFor('reply_style')}
            onSave={(reply_style) => save('reply_style', { settings: { reply_style } })}
          />
        </SettingsGroup>

        <BotMemoryGroup botId={bot.bot_id} name={bot.name} />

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

function styleChoices<T extends string>(choices: readonly BotStyleChoice<T>[], t: TFunction): Choice<T>[] {
  return choices.map((c) => ({ value: c.value, label: t(c.label), desc: t(c.desc) }));
}
