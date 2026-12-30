import { useState, type ReactNode } from 'react';
import { useTranslation } from 'react-i18next';
import { ChevronUp } from 'lucide-react';
import { Loader } from '@/components/ui/loader';
import { Popover, PopoverContent, PopoverTrigger } from '@/components/ui/popover';
import { consoleUrl } from '@/config/supportLinks';
import { useLocale } from '@/hooks/useLocale';
import { compactNumber } from '@/lib/format';
import { cn } from '@/lib/utils';
import type { Computer } from '@/types/api';
import type { WarmingDisplay } from '../../utils/warmWorkspace';
import type { UsageTotals } from '../../utils/api';
import { isBotUsage } from '../../utils/threadUsage';
import type { TokenUsage } from '../../session/tokenUsage';
import { connectionLineShows, ownConnection, statusIsConnection } from '../../utils/computerStatus';
import { openComputersPanel } from '../../hooks/computerPanelStore';
import { useThisMac, type ThisMac } from '../../hooks/useRemoteControl';
import { useMachinePower } from '../../hooks/useComputerActions';
import { useThreadUsage } from '../../hooks/useThreadUsage';
import { computerIdentity } from '../ComputerBadge';
import { ComputerStatusIndicator } from '../computerStatusUi';
import { PowerButton, StartFailureAction, StartFailureNote } from '../computerParts';
import { ConnectionNotes } from '../connectionNote';
import { MacTroubleNotice } from '../MacTroubleNotice';
import { startFailureView } from '../startFailure';
import { denialMessage } from '../../utils/denialMessage';
import '../computerCards.css';
import { ThreadUsagePanel } from './ThreadUsagePanel';
import { useDeploymentSpend } from './useDeploymentSpend';

const TRIGGER = cn(
  'press tap-target inline-flex min-w-0 max-w-full items-center gap-1.5 rounded-md px-1.5 py-0.5 outline-hidden transition-colors',
  'hover:bg-foreground/5 hover:text-(--color-text-secondary) data-[state=open]:bg-foreground/5 data-[state=open]:text-(--color-text-secondary)',
  'focus-visible:ring-2 focus-visible:ring-ring',
);

const PANEL = 'rounded-xl border-(--color-border-elevated) bg-(--color-bg-elevated) p-3 text-xs text-(--color-text-primary) shadow-lg tabular-nums';

/**
 * The line under the composer: the computer the thread runs on, and what the
 * thread has used. It sits on the composer's ground, so it has no surface of
 * its own, and each side opens a popover with the rest. A `note` takes the
 * computer's place: in a workspace bot's chat what the reader needs there is
 * who reads the chat and who pays. While the computer starts, the note gives
 * way to saying so, since a turn waits on it.
 */
export function ComposerStatusBar({ computer, starting, threadId, botId = null, tokenUsage, running, active = true, note }: {
  computer: Computer | null;
  /** Said here rather than as a line in the transcript, since the start is
   *  the computer's. It shows before the computer's row is read, too. */
  starting: WarmingDisplay;
  threadId: string | null;
  /** The person's bot whose own conversation the thread is: the usage is then
   *  all of the bot's, with the threads it handed work to. */
  botId?: string | null;
  /** Ahead of the server's count while a run goes: the server's rows are
   *  written only once the run settles. */
  tokenUsage: TokenUsage | null;
  running: boolean;
  /** False in a chat view kept mounted off screen. */
  active?: boolean;
  note?: ReactNode;
}) {
  const usageQuery = useThreadUsage(threadId, { botId, active });
  if (!computer && !starting && !threadId && !note) return null;
  return (
    <div className="flex w-full items-center justify-between gap-3 px-1 pt-1.5 text-xs text-(--color-text-tertiary) tabular-nums">
      <div className="min-w-0">
        {note
          ? starting ? <StartingChip archived={starting === 'archived'} /> : note
          : (computer || starting) && <ComputerButton computer={computer} starting={starting} />}
      </div>
      {threadId && <UsageButton threadId={threadId} botId={botId} query={usageQuery} tokenUsage={tokenUsage} running={running} />}
    </div>
  );
}

function StartingChip({ archived }: { archived: boolean }) {
  const { t } = useTranslation();
  return (
    <span role="status" className="inline-flex flex-none items-center gap-1.5">
      <span aria-hidden="true" className="inline-flex"><Loader size={10} className="text-(--color-accent-primary)" /></span>
      <span>{t(archived ? 'chatView:chat.statusBar.restoring' : 'chatView:chat.statusBar.starting')}</span>
    </span>
  );
}

function ComputerButton({ computer, starting }: { computer: Computer | null; starting: WarmingDisplay }) {
  const { t } = useTranslation();
  const Icon = computer ? computerIdentity(t, computer, false).icon : null;
  const archived = starting === 'archived';
  const shown = computer && !starting ? startFailureView(computer) : null;
  // Held here, not in the popover, so a Start still running or refused when
  // the popover closes is still shown when it opens again.
  const power = useMachinePower(computer?.computer_id ?? '');
  // Open, the popover's lines announce the connection, so the trigger's dot
  // does not say it a second time.
  const [open, setOpen] = useState(false);
  const thisMac = useThisMac({ enabled: computer?.kind === 'ssh' });
  const trouble = computer && thisMac.of(computer)?.trouble;
  const network = !starting && computer ? ownConnection(computer)?.helper?.network : null;
  const noteSpeaks = !!computer && !shown?.failure && connectionLineShows(computer);

  return (
    <Popover open={open} onOpenChange={setOpen}>
      <PopoverTrigger asChild>
        <button
          type="button"
          className={TRIGGER}
          aria-label={computer ? t('chatView:chat.statusBar.computer', { name: computer.name }) : t('chatView:chat.statusBar.computerPanel')}
        >
          {computer && Icon && (
            <>
              <Icon aria-hidden="true" className="size-3.5 flex-none" />
              <span className="min-w-0 truncate">{computer.name}</span>
            </>
          )}
          {starting ? (
            <StartingChip archived={archived} />
          ) : computer && (
            <ComputerStatusIndicator
              computer={computer}
              glyphSize={10}
              glyphOnly
              connectionSpokenElsewhere={open}
              className="flex-none"
            />
          )}
          <ChevronUp aria-hidden="true" className="size-3 flex-none opacity-70" />
        </button>
      </PopoverTrigger>
      <PopoverContent
        side="top"
        align="start"
        sideOffset={6}
        aria-label={t('chatView:chat.statusBar.computerPanel')}
        className={cn('w-72', PANEL)}
      >
        {computer && Icon && (
          <div className="flex items-center gap-2">
            <Icon aria-hidden="true" className="size-4 flex-none text-(--color-text-tertiary)" />
            <span className="min-w-0 flex-1 truncate text-[0.8125rem] font-medium">{computer.name}</span>
            {!starting && (
              <ComputerStatusIndicator
                computer={computer}
                glyphSize={10}
                connectionSpokenElsewhere={noteSpeaks && !network}
                className="flex-none text-(--color-text-secondary)"
              />
            )}
          </div>
        )}
        {starting ? (
          <>
            <div className="mt-1.5 flex items-center gap-1.5 text-(--color-text-secondary)">
              <span aria-hidden="true" className="inline-flex"><Loader size={10} className="text-(--color-accent-primary)" /></span>
              <span>{t(archived ? 'chatView:chat.workspaceStateArchivedTitle' : 'chatView:chat.workspaceStateStartingTitle')}</span>
            </div>
            <p className="mt-2 leading-relaxed text-(--color-text-tertiary)">
              {t(archived ? 'chatView:chat.workspaceStateArchivedBody' : 'chatView:chat.workspaceStateStartingBody')}
            </p>
            {archived && (
              <p className="mt-2 leading-relaxed text-(--color-text-tertiary)">{t('chatView:chat.workspaceStateArchivedFootnote')}</p>
            )}
          </>
        ) : computer && (
          <>
            {/* A plain Start after a failed one would only fail again, so
                the reason and its fix come first, as in the details. */}
            {shown?.failure ? (
              <StartFailureNote failure={shown.failure} computer={computer} stale={shown.stale} className="mt-2" />
            ) : trouble ? (
              <MacTroubleNotice trouble={trouble} computer={computer} className="mt-2 px-3" />
            ) : statusIsConnection(computer) ? (
              <ConnectionNotes
                computer={computer}
                className="mt-1.5 leading-relaxed"
                brief
                onKeepAwake={() => openComputersPanel({ view: 'details', computerId: computer.computer_id, focus: 'keepAwake' })}
              />
            ) : (
              <p className="mt-1.5 leading-relaxed text-(--color-text-tertiary)">{t('chatView:chat.statusBar.computerNote')}</p>
            )}
          </>
        )}
        {computer && <ComputerActions computer={computer} thisMac={thisMac.of(computer)} starting={!!starting} power={power} />}
      </PopoverContent>
    </Popover>
  );
}

/** Details, and Start or Stop once no start is under way (never for a
 *  machine the user brings, see `PowerButton`). The fix for a failed start
 *  opens the details, where its dialog lives. */
function ComputerActions({ computer, thisMac, starting, power: { powerBusy, power, error } }: {
  computer: Computer;
  thisMac: ThisMac | null;
  starting: boolean;
  power: ReturnType<typeof useMachinePower>;
}) {
  const { t } = useTranslation();
  const openDetails = () => openComputersPanel({ view: 'details', computerId: computer.computer_id });
  const actions = { powerBusy, power, reinstall: openDetails, reconnect: openDetails };
  return (
    <>
    {/* A refused Start or Stop says why, as the computer's details do. */}
    {error != null && (
      <p role="alert" className="mt-2 text-(--color-icon-danger)">{denialMessage(error, t)}</p>
    )}
    <div className="mt-2 flex items-center gap-2">
      <button
        type="button"
        className="press tap-target mr-auto rounded-sm text-(--color-text-secondary) underline-offset-2 outline-hidden hover:text-(--color-text-primary) hover:underline focus-visible:ring-2 focus-visible:ring-ring"
        onClick={openDetails}
      >
        {t('chatView:chat.statusBar.computerDetails')}
      </button>
      {!starting && (
        <>
          <StartFailureAction computer={computer} thisMac={thisMac} actions={actions} />
          <PowerButton computer={computer} actions={actions} />
        </>
      )}
    </div>
    </>
  );
}

function UsageButton({ threadId, botId, query, tokenUsage, running }: {
  threadId: string;
  botId: string | null;
  query: ReturnType<typeof useThreadUsage>;
  tokenUsage: TokenUsage | null;
  running: boolean;
}) {
  const { t } = useTranslation();
  const locale = useLocale();
  const usage = query.data;
  // The live count holds the server's and the calls of the run still going,
  // so it wins while it is ahead.
  const live = tokenUsage ? tokenUsage.totalInput + tokenUsage.totalOutput : 0;
  const bot = usage && isBotUsage(usage) ? usage : null;
  const tokens = bot
    ? Math.max(live, bot.conversation.tokens) + bot.handed_off.tokens
    : Math.max(live, usage?.tokens.total ?? 0);
  const label = bot
    ? t('chatView:chat.usagePanel.bot.scope', { name: bot.name })
    : t('chatView:chat.statusBar.usage');
  // A failed first read keeps the button, so its panel can offer Retry.
  if (!usage && tokens === 0 && !query.isError) return null;

  return (
    // Opening rereads it: a paid call can settle after its turn's end.
    <Popover onOpenChange={(open) => { if (open) void query.refetch(); }}>
      <PopoverTrigger asChild>
        <button type="button" className={cn(TRIGGER, 'flex-none')} aria-label={label}>
          <span>{t('chatView:chat.statusBar.tokens', { amount: compactNumber(tokens, locale) })}</span>
          {usage && usage.charged_credits > 0 && <Spend usage={usage} />}
          <ChevronUp aria-hidden="true" className="size-3 flex-none opacity-70" />
        </button>
      </PopoverTrigger>
      <PopoverContent
        side="top"
        align="end"
        sideOffset={6}
        aria-label={label}
        // Focus lands on the panel: on its first control it would open that
        // control's hint over the figures.
        onOpenAutoFocus={(e) => {
          e.preventDefault();
          (e.currentTarget as HTMLElement).focus();
        }}
        // As tall as the screen leaves room for, so its list scrolls only past that.
        className={cn('flex max-h-[min(36rem,var(--radix-popover-content-available-height))] w-96 max-w-[calc(100vw-2rem)] flex-col', PANEL)}
      >
        <ThreadUsagePanel
          usage={usage}
          detailsUrl={consoleUrl(botId ? `usage?bot=${encodeURIComponent(botId)}` : `usage?thread=${encodeURIComponent(threadId)}`)}
          running={running}
          failed={query.isError && !usage}
          onRetry={() => void query.refetch()}
        />
      </PopoverContent>
    </Popover>
  );
}

function Spend({ usage }: { usage: UsageTotals }) {
  const spend = useDeploymentSpend(usage.credits_per_usd);
  return (
    <>
      <span aria-hidden="true" className="opacity-60">·</span>
      <span>{spend(usage.charged_credits)}</span>
    </>
  );
}
