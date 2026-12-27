/**
 * A workspace bot's settings page, for its workspace's managers and the
 * person who made it, opened from its row in the sidebar's Bots section and
 * from its chat's header. It lives in its workspace, so it has no seats and
 * no place of a person's; in their stead where it lives (and a move to
 * another workspace), who changes it, the calls to it, the workspace's
 * memory it works with, and a way to start its calls over. Each row saves on
 * its own, at once, as a person's bot's do. Anyone else in the workspace who
 * lands here reads it with every control off.
 */
import { useId, useRef, useState, type ReactNode } from 'react';
import { useNavigate, useParams } from 'react-router';
import { ArrowLeft } from 'lucide-react';
import { useTranslation } from 'react-i18next';
import type { TFunction } from 'i18next';
import { Button } from '@/components/ui/button';
import { Textarea } from '@/components/ui/textarea';
import ConfirmDialog from '@/components/ui/confirm-dialog';
import PageLoading from '@/components/PageLoading/PageLoading';
import { usePageTabTitle } from '@/components/PageTabs/usePageTabTitle';
import { apiErrorDetailMessage, apiErrorObject, apiErrorStatus } from '@/api/errors';
import { useBot, useBotOptions } from '@/hooks/useBots';
import { useLocale } from '@/hooks/useLocale';
import { useNow } from '@/hooks/useNow';
import {
  useDeleteWorkspaceBot, useSaveWorkspaceBotMemory, useResetWorkspaceBot, useUpdateWorkspaceBot,
  useUploadWorkspaceBotPhoto, useWorkspaceBot, useWorkspaceBotMemory,
} from '@/hooks/useWorkspaceBots';
import { relativeTime } from '@/lib/format';
import { WORKSPACE_BOT_MEMORY_MAX_BYTES, type WorkspaceBot, type WorkspaceBotPatch } from '@/types/workspaceBots';
import { botCallsPath } from '@/pages/ChatAgent/utils/chatRoutes';
import { useOpenBotChat } from '@/pages/ChatAgent/components/bots/useOpenBotChat';
import { SettingRow, SettingsCardBody, SettingsGroup } from '@/pages/Settings/components/SettingsLayout';
import { BotAvatar } from '@/pages/ChatAgent/components/bots/BotAvatar';
import { BotModelMenu } from '@/pages/ChatAgent/components/bots/BotPickers';
import { BOT_REPLY_STYLES, botReplyStyle } from '@/pages/ChatAgent/components/bots/botStyles';
import '@/pages/Settings/Settings.css';
import { ChoiceRow, RowError, refusalLine } from './rowParts';
import { BriefGroup, ToolsGroup } from './BotBriefGroups';
import { LookGroup } from './BotLookGroup';
import { DescriptionRow, EditorsRow, HandleRow, NameRow, WorkspaceRow } from './aboutRows';
import { MoveBotDialog } from './MoveBotDialog';

const MEMORY_MAX_KB = WORKSPACE_BOT_MEMORY_MAX_BYTES / 1024;

export default function SharedBotSettings() {
  const { botId = '' } = useParams<{ botId: string }>();
  const { t } = useTranslation();
  // Read again on arrival: another editor may have changed it.
  const { bot, isPending, isError } = useWorkspaceBot(botId, { fresh: true });
  usePageTabTitle(bot?.name);

  let body: ReactNode;
  if (bot) body = <SharedBotSettingsBody key={bot.bot_id} bot={bot} />;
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

function SharedBotSettingsBody({ bot }: { bot: WorkspaceBot }) {
  const { t } = useTranslation();
  const navigate = useNavigate();
  const update = useUpdateWorkspaceBot(bot.bot_id);
  const upload = useUploadWorkspaceBotPhoto(bot.bot_id);
  const remove = useDeleteWorkspaceBot();
  const { data: options } = useBotOptions();
  const [confirmingDelete, setConfirmingDelete] = useState(false);
  const [moving, setMoving] = useState(false);
  const [rowErrors, setRowErrors] = useState<Readonly<Record<string, string>>>({});
  const setRowError = (row: string, message: string | null) => setRowErrors(({ [row]: _, ...rest }) => (
    message ? { ...rest, [row]: message } : rest
  ));
  const workspace = bot.workspace.name ?? t('bots:shared.thisWorkspace');
  const editable = bot.can_edit;
  // The viewer's own chat with it, from their bots list, which lists every
  // bot of the workspaces they reach.
  const listed = useBot(bot.bot_id).bot;
  const openBotChat = useOpenBotChat();
  const openChat = () => { if (listed) openBotChat(listed); };

  /** Saves one row, as a person's bot's settings do: only the latest save of
   *  a row may leave its error. Resolves whether it was saved. */
  const latest = useRef<Record<string, number>>({});
  const save = (row: string, patch: WorkspaceBotPatch, onTaken?: () => void): Promise<boolean> => {
    setRowError(row, null);
    const mine = (latest.current[row] ?? 0) + 1;
    latest.current[row] = mine;
    return update.mutateAsync(patch).then(() => true, (err: unknown) => {
      if (latest.current[row] !== mine) return false;
      if (apiErrorObject(err)?.type === 'handle_taken' && onTaken) onTaken();
      else setRowError(row, refusalLine(err, t));
      return false;
    });
  };
  const errorFor = (row: string) => rowErrors[row] ?? null;

  return (
    <div className="settings-column">
      <header className="settings-head">
        {listed && <button
          type="button"
          onClick={openChat}
          className="mb-4 inline-flex items-center gap-1.5 text-[0.8125rem] transition-colors hover:text-(--color-text-primary)"
          style={{ color: 'var(--color-text-tertiary)' }}
          data-testid="shared-bot-back-to-chat"
        >
          <ArrowLeft aria-hidden="true" className="h-3.5 w-3.5" />
          {t('bots:settings.backToChat', { name: bot.name })}
        </button>}
        <div className="flex items-center gap-4">
          <BotAvatar name={bot.name} size={64} look={bot.settings.avatar} />
          <div className="min-w-0">
            <h1 className="page-head-title truncate">{bot.name}</h1>
            <p className="settings-head-def">
              <span className="font-mono">@{bot.handle}</span>
              <span aria-hidden="true"> · </span>
              {t('bots:shared.inWorkspace', { workspace })}
            </p>
          </div>
        </div>
        {!editable && (
          <p data-testid="shared-bot-read-only" className="mt-4 text-[0.8125rem] leading-relaxed" style={{ color: 'var(--color-text-secondary)' }}>
            {t('bots:shared.readOnly', { workspace })}
          </p>
        )}
      </header>

      <div className="settings-content">
        {/* Read-only, every control in the groups is off. */}
        <fieldset disabled={!editable} className="contents">
          <LookGroup
            bot={bot}
            options={options}
            save={save}
            errorFor={errorFor}
            uploadPhoto={(file) => upload.mutateAsync(file)}
          />

          <SettingsGroup title={t('bots:settings.about')}>
            <NameRow bot={bot} error={errorFor('name')} onSave={(name) => void save('name', { name })} />
            <HandleRow
              bot={bot}
              error={errorFor('handle')}
              description={t('bots:shared.handleDesc')}
              onSave={(handle, onTaken) => void save('handle', { handle }, onTaken)}
            />
            <DescriptionRow
              bot={bot}
              error={errorFor('description')}
              description={t('bots:shared.descriptionDesc', { workspace })}
              onSave={(description) => save('description', { description })}
            />
            <WorkspaceRow workspace={workspace} onMove={editable ? () => setMoving(true) : undefined} />
            <EditorsRow workspace={workspace} />
          </SettingsGroup>

          <BriefGroup bot={bot} options={options} save={save} errorFor={errorFor} />

          <ToolsGroup bot={bot} options={options} save={save} errorFor={errorFor} />

          <SettingsGroup title={t('bots:settings.runs')}>
            <SharedModelRow bot={bot} error={errorFor('model')} onSave={(patch) => void save('model', patch)} />
          </SettingsGroup>

          <SettingsGroup title={t('bots:settings.experiments')} description={t('bots:settings.experimentsDesc')}>
            <ChoiceRow
              label={t('bots:settings.replyStyle.label')}
              description={t('bots:shared.replyStyleDesc')}
              choices={BOT_REPLY_STYLES.map((c) => ({ value: c.value, label: t(c.label), desc: t(c.desc) }))}
              value={botReplyStyle(bot)}
              error={errorFor('reply_style')}
              onSave={(reply_style) => void save('reply_style', { settings: { reply_style } })}
            />
          </SettingsGroup>

          {editable && <StartOverGroup bot={bot} />}
        </fieldset>

        {/* Outside the fieldset: a reader still selects and scrolls it. */}
        <MemoryGroup bot={bot} workspace={workspace} />

        {/* Outside it too: a reader sees the calls from the chats they reach. */}
        <SettingsGroup>
          <SettingRow label={t('bots:shared.calls')} description={t('bots:shared.callsDesc', { name: bot.name })}>
            <Button
              type="button"
              variant="outline"
              size="sm"
              data-testid="shared-bot-open-calls"
              onClick={() => navigate(botCallsPath(bot.bot_id))}
            >
              {t('bots:shared.openCalls')}
            </Button>
          </SettingRow>
        </SettingsGroup>

        {editable && (
          <SettingsGroup>
            <SettingRow label={t('bots:settings.delete')} description={t('bots:shared.deleteDesc', { workspace })}>
              <Button type="button" variant="outline" size="sm" onClick={() => setConfirmingDelete(true)} disabled={remove.isPending}>
                {t('bots:settings.delete')}
              </Button>
            </SettingRow>
            {errorFor('delete') && <SettingsCardBody><RowError message={errorFor('delete')!} /></SettingsCardBody>}
          </SettingsGroup>
        )}
      </div>

      {editable && <MoveBotDialog bot={bot} open={moving} onOpenChange={setMoving} />}

      <ConfirmDialog
        open={confirmingDelete}
        onOpenChange={setConfirmingDelete}
        title={t('bots:settings.deleteTitle', { name: bot.name })}
        message={t('bots:shared.deleteMessage', { name: bot.name, workspace })}
        confirmLabel={t('bots:settings.delete')}
        onConfirm={async () => {
          try {
            await remove.mutateAsync(bot);
            navigate('/chat');
          } catch (err) {
            setRowError('delete', busyLine(err, t) ?? t('bots:settings.deleteFailed'));
          }
        }}
      />
    </div>
  );
}

/** The server's words for a bot that is working (409 `bot_busy`), or null. */
function busyLine(err: unknown, t: TFunction): string | null {
  return apiErrorObject(err)?.type === 'bot_busy' ? apiErrorDetailMessage(err, t) : null;
}

/**
 * The model and effort its chats and calls run on; null follows the
 * default. The model is checked against the editor's own; a caller who
 * cannot run it is given another by their turn.
 */
function SharedModelRow({ bot, error, onSave }: {
  bot: WorkspaceBot;
  error: string | null;
  onSave: (patch: WorkspaceBotPatch) => void;
}) {
  const { t } = useTranslation();
  const noteId = useId();
  const labelId = useId();
  const id = useId();
  const value = { model: bot.llm_model ?? null, effort: bot.reasoning_effort ?? null };
  return (
    <SettingRow
      label={t('bots:model.label')}
      labelId={labelId}
      description={<span id={noteId}>{t('bots:shared.modelDesc')}</span>}
      wide
    >
      <BotModelMenu
        id={id}
        labelledBy={`${labelId} ${id}`}
        value={value}
        inHome={false}
        describedBy={noteId}
        invalid={!!error}
        onChange={(next) => {
          const patch: WorkspaceBotPatch = {};
          if (next.model !== value.model) patch.model = next.model;
          if (next.effort !== value.effort) patch.effort = next.effort;
          if (Object.keys(patch).length) onSave(patch);
        }}
      />
      {error && <RowError message={error} />}
    </SettingRow>
  );
}

/** The bytes `text` takes as the server stores it. */
function byteSize(text: string): number {
  return new TextEncoder().encode(text).length;
}

/** What a draft was begun from: the text, and when that was last changed. */
interface MemoryRead {
  text: string;
  at: string | null;
}

/** `draft`, begun from `read`, with what `latest` has done since: the lines it
 *  dropped go, unless the draft changed them, and those it gained join at the
 *  end. A line both changed is there twice, for the editor to settle. */
function withLatest(draft: string, read: string, latest: string): string {
  // A textarea hands back "\n" whatever break the file has.
  const lines = (text: string) => text.split(/\r\n|\r|\n/);
  const before = new Set(lines(read));
  const now = lines(latest);
  const kept = lines(draft).filter((line) => !line.trim() || !before.has(line) || now.includes(line));
  const known = new Set([...before, ...kept]);
  const gained = now.filter((line) => line.trim() && !known.has(line));
  return gained.length ? `${kept.join('\n').replace(/\n+$/, '')}\n${gained.join('\n')}\n` : kept.join('\n');
}

/**
 * The memory of the bot's workspace, which every chat and call there
 * carries: read and written whole. Everyone the workspace reaches reads it
 * here; only someone who may change the bot edits it. The agent writes it as
 * it works, so a draft is held apart from the saved text until its save
 * lands or the editor drops it, and it belongs to the workspace it was read
 * from: a bot that moves leaves the draft behind. What the bot saved since the
 * draft was begun joins the draft before it can be saved over.
 */
function MemoryGroup({ bot, workspace }: { bot: WorkspaceBot; workspace: string }) {
  const { t } = useTranslation();
  const locale = useLocale();
  const now = useNow();
  const id = useId();
  const noteId = useId();
  const editable = bot.can_edit;
  const memory = useWorkspaceBotMemory(bot.bot_id, true);
  const saveMemory = useSaveWorkspaceBotMemory(bot.bot_id);
  const [heldDraft, setHeld] = useState<{ text: string; from: string; read: MemoryRead } | null>(null);
  const [error, setError] = useState<'moved' | 'changed' | 'tooLarge' | 'failed' | null>(null);
  const source = memory.data?.workspace_id;
  const ours = heldDraft && heldDraft.from === source ? heldDraft : null;
  const held = ours?.text ?? null;
  const saved = memory.data?.content ?? '';
  const read = ours?.read ?? { text: saved, at: memory.data?.modified_at ?? null };
  const draft = held ?? saved;
  const dirty = held !== null && held !== saved;
  const tooLarge = byteSize(draft) > WORKSPACE_BOT_MEMORY_MAX_BYTES;
  const tooLargeLine = t('bots:shared.memory.tooLarge', { size: MEMORY_MAX_KB });

  // Read again and bring what the bot saved into the draft, for the editor to
  // look over and save.
  const takeChanges = async () => {
    const { data } = await memory.refetch();
    if (!data || data.workspace_id !== source) {
      setError('failed');
      return;
    }
    const latest = { text: data.content, at: data.modified_at ?? null };
    setHeld((h) => h && { ...h, text: withLatest(h.text, h.read.text, latest.text), read: latest });
    setError('changed');
  };

  const submit = () => {
    if (!source) return;
    const sent = draft;
    setError(null);
    saveMemory.mutate({ content: sent, workspaceId: source, modifiedAt: read.at }, {
      // Typed on while it saved: the rest of the draft begins from what was saved.
      onSuccess: (now) => setHeld((h) => (
        !h || h.text === sent ? null : { ...h, read: { text: now.content, at: now.modified_at ?? null } }
      )),
      onError: (err) => {
        const refused = apiErrorObject(err)?.type;
        if (refused === 'bot_moved') {
          setHeld(null);
          setError('moved');
        } else if (refused === 'memory_changed') {
          void takeChanges();
        } else {
          setError(apiErrorStatus(err) === 413 ? 'tooLarge' : 'failed');
        }
      },
    });
  };
  const errorLine = error === 'moved' ? t('bots:shared.memory.moved', { workspace })
    : error === 'changed' ? t('bots:shared.memory.changedSince')
    : error === 'tooLarge' ? tooLargeLine
    : error === 'failed' ? t('bots:shared.memory.saveFailed')
    : tooLarge ? tooLargeLine : null;

  let content: ReactNode;
  if (memory.isPending) {
    content = <p className="text-xs" style={{ color: 'var(--color-text-tertiary)' }}>{t('bots:shared.memory.loading')}</p>;
  } else if (memory.isError && !memory.data) {
    content = (
      <p className="text-xs" style={{ color: 'var(--color-text-tertiary)' }}>
        {t('bots:shared.memory.loadFailed')}{' '}
        <button type="button" className="underline underline-offset-4" onClick={() => void memory.refetch()}>
          {t('common.retry')}
        </button>
      </p>
    );
  } else {
    const changed = memory.data?.modified_at ? relativeTime(memory.data.modified_at, locale, now) : '';
    content = (
      <>
        <Textarea
          id={id}
          data-testid="shared-bot-memory"
          rows={10}
          value={draft}
          aria-describedby={noteId}
          aria-invalid={tooLarge || undefined}
          placeholder={t('bots:shared.memory.empty', { name: bot.name })}
          readOnly={!editable}
          onChange={(e) => { if (source) setHeld({ text: e.target.value, from: source, read }); setError(null); }}
          className="resize-y font-mono text-xs leading-relaxed"
        />
        <div className="flex flex-wrap items-center justify-end gap-2">
          <p id={noteId} className="mr-auto text-xs" style={{ color: 'var(--color-text-tertiary)' }}>
            {changed ? t('bots:shared.memory.changed', { time: changed }) : t('bots:shared.memory.limit', { size: MEMORY_MAX_KB })}
          </p>
          {editable && dirty && (
            <>
              <Button type="button" variant="ghost" size="sm" onClick={() => { setHeld(null); setError(null); }}>
                {t('common.cancel')}
              </Button>
              <Button type="button" size="sm" disabled={tooLarge || saveMemory.isPending} aria-busy={saveMemory.isPending} onClick={submit}>
                {t('common.save')}
              </Button>
            </>
          )}
        </div>
        {errorLine && <RowError message={errorLine} />}
      </>
    );
  }
  return (
    <SettingsGroup title={t('bots:shared.memory.title')} description={t('bots:shared.memory.desc', { workspace })}>
      {editable && <SettingRow label={t('bots:shared.memory.label')} htmlFor={id} />}
      <SettingsCardBody className="flex flex-col gap-2 py-3">{content}</SettingsCardBody>
    </SettingsGroup>
  );
}

/** Clears its conversation for every group chat; the memory and everyone's
 *  own chats with it stay. */
function StartOverGroup({ bot }: { bot: WorkspaceBot }) {
  const { t } = useTranslation();
  const reset = useResetWorkspaceBot(bot.bot_id);
  const [confirming, setConfirming] = useState(false);
  const [status, setStatus] = useState<{ ok: boolean; text: string } | null>(null);
  return (
    <SettingsGroup>
      <SettingRow label={t('bots:shared.startOver')} description={t('bots:shared.startOverDesc')}>
        <Button
          type="button"
          variant="outline"
          size="sm"
          onClick={() => { setStatus(null); setConfirming(true); }}
          disabled={reset.isPending}
        >
          {t('bots:shared.startOver')}
        </Button>
      </SettingRow>
      {status && (
        <SettingsCardBody>
          {status.ok
            ? <p role="status" className="mt-1 text-xs" style={{ color: 'var(--color-text-tertiary)' }}>{status.text}</p>
            : <RowError message={status.text} />}
        </SettingsCardBody>
      )}
      <ConfirmDialog
        open={confirming}
        onOpenChange={setConfirming}
        title={t('bots:shared.startOverTitle', { name: bot.name })}
        message={t('bots:shared.startOverMessage', { name: bot.name })}
        confirmLabel={t('bots:shared.startOver')}
        onConfirm={async () => {
          try {
            await reset.mutateAsync();
            setStatus({ ok: true, text: t('bots:shared.startOverDone') });
          } catch (err) {
            const reason = apiErrorObject(err) ? apiErrorDetailMessage(err, t) : null;
            setStatus({ ok: false, text: reason ?? t('bots:shared.startOverFailed') });
          }
        }}
      />
    </SettingsGroup>
  );
}
