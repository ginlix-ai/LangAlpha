import type React from 'react';
import { useTranslation } from 'react-i18next';
import { Clock } from 'lucide-react';
import { PresenceFold } from '@/components/ui/Disclosure';
import { Loader } from '@/components/ui/loader';
import { AnimatePresence, motion, useReducedMotion } from '@/lib/framer';
import { DURATION, EASE_COLLAPSE, TWEEN } from '@/lib/motion';
import { useModelName } from '@/hooks/useModelName';
import type { ModelStatus, TurnStatus } from '../../session/types';
import type { RetiredModel } from '../../hooks/useThreadModel';
import { useWaitingAutomations } from '../../../Automations/hooks/useWaitingAutomations';
import { QueuedAutomationNotice } from '../QueuedAutomationNotice';
import { CliQueueLine } from '../CliQueueNotice';
import { ModelStatusPill } from './ModelStatusPill';
import { RetiredModelNotice } from './RetiredModelNotice';
import { StatusLine } from './StatusLine';
import { CompactingLine } from './CompactingLine';
import type { Compaction } from './compaction';

/** A row with a surface of its own under the lines (the thread's error, its
 *  computer's warnings), which decides on its own whether it shows. */
export interface ThreadNotice {
  key: string;
  node: React.ReactNode;
}

/** Finds the block TranscriptStatus renders (its `data-transcript-status`). */
export const TRANSCRIPT_STATUS_SELECTOR = '[data-transcript-status]';

interface TranscriptStatusProps {
  modelStatus: ModelStatus | null;
  isLoading: boolean;
  retired: RetiredModel | null;
  /** What the turn waits on. Its computer's start is not said here: the
   *  computer's button under the composer says it. */
  turnStatus: TurnStatus;
  /** The model the thread runs, which a hand-off's wait names. */
  model: string | null;
  /** The compaction under way, unless the transcript draws it above the
   *  message whose turn it holds (MessageList's `holdLine`). A send held
   *  behind one is said here, not as the hold's own line. */
  compaction: Compaction | null;
  queuedSend: string | false;
  /** The thread whose due automations wait for its turn to end. */
  threadId: string;
  active: boolean;
  /** The turn waits for its computer, or its stream still tries it. */
  computerWait?: React.ReactNode;
  /** In the block so a reader at the end sees one arrive as they see a line. */
  notices?: readonly ThreadNotice[];
  /** The notices went to the docked composer: they leave here at once, since
   *  closing would keep a second copy mounted (and a warning's alert read out
   *  twice) while the composer already shows them. */
  noticesDocked?: boolean;
}

/* The thread's status lines, under the last reply and in the transcript's
   flow. Above the composer they floated over whatever scrolled beneath them
   and read as part of it. The block is always mounted: useChatScroll watches
   it so a reader at the end sees a line arrive. The gap above it belongs to
   its first line, so with nothing to say it takes no room.
   Reconnecting is not one of them: it floats over the composer instead
   (ReconnectingChip), since a reconnect that catches up would take its line
   out from under a reader at the end and drop the reply by its height.

   A line fades in, and leaves by fading as its height closes, gap included:
   under a reader at the end, a line that vanished at once would drop the
   reply by its height in one frame. Lines already showing when the transcript
   mounts (a thread opening, a tab coming back) are simply there.
   A notice leaves the same way when the host takes it away (an error
   cleared, the workspace's computer gone). One that hides itself (dismissed,
   or its condition read as cleared) still goes at once: only it knows, and
   the block sees no more than an empty row. */
export function TranscriptStatus({
  modelStatus,
  isLoading,
  retired,
  turnStatus: { turnHeld, cliQueue },
  model,
  compaction,
  queuedSend,
  threadId,
  active,
  computerWait,
  notices = [],
  noticesDocked = false,
}: TranscriptStatusProps): React.ReactElement {
  const { t } = useTranslation();
  const reducedMotion = useReducedMotion();
  const lines: { key: string; node: React.ReactNode }[] = [];
  if (modelStatus && isLoading) {
    lines.push({ key: 'model', node: <ModelStatusPill modelStatus={modelStatus} isLoading={isLoading} /> });
  }
  if (retired) lines.push({ key: 'retired', node: <RetiredModelNotice {...retired} /> });
  if (turnHeld !== null && turnHeld !== 'compact') {
    lines.push({ key: 'turnHeld', node: <TurnHeldLine reason={turnHeld} model={model} /> });
  }
  if (cliQueue) lines.push({ key: 'cliQueue', node: <CliQueueLine wait={cliQueue} /> });
  if (computerWait) lines.push({ key: 'computer', node: computerWait });
  if (compaction) lines.push({ key: 'compacting', node: <CompactingLine {...compaction} /> });
  if (queuedSend) {
    lines.push({
      key: 'queued',
      node: (
        <StatusLine
          glyph={<Clock className="h-3.5 w-3.5" style={{ color: 'var(--color-accent-primary)' }} />}
          title={queuedSend === '…' ? undefined : queuedSend}
        >
          {t('chatView:chat.queuedSend')}
        </StatusLine>
      ),
    });
  }
  const waiting = useWaitingAutomations(threadId, active);
  if (waiting.length) lines.push({ key: 'automations', node: <QueuedAutomationNotice runs={waiting} /> });
  const exit = reducedMotion ? { duration: 0 } : { duration: DURATION.exit, ease: EASE_COLLAPSE };
  const row = {
    initial: { opacity: 0 },
    animate: { opacity: 1, transition: reducedMotion ? { duration: 0 } : TWEEN.quick },
  };
  // A leaving child has no props left to read, so whether it closes or goes
  // at once reaches it through AnimatePresence's `custom`.
  const noticeRow = {
    ...row,
    className: 'overflow-hidden',
    variants: {
      gone: (docked: boolean) => ({ opacity: 0, height: 0, transition: docked ? { duration: 0 } : exit }),
    },
    exit: 'gone',
  };
  return (
    <div data-transcript-status className="flex flex-col">
      <AnimatePresence initial={false} custom={noticesDocked}>
        {/* Its own box rather than the first line's, which a line leaving
            from the top would hand to the next one in a frame while its own
            was still closing. It closes with the block's last line. */}
        {lines.length > 0 && (
          <PresenceFold key="gap"><div aria-hidden className="h-3" /></PresenceFold>
        )}
        {lines.map(({ key, node }) => (
          // One that comes back while it closes opens again, as the row of a
          // computer that drops, returns and drops again does.
          <PresenceFold key={key}>
            <motion.div {...row}>{node}</motion.div>
          </PresenceFold>
        ))}
        {/* Each notice's gap is inside its own closing box, and hidden with
            it while the notice renders nothing. */}
        {notices.map(({ key, node }) => (
          <motion.div key={`notice:${key}`} {...noticeRow} custom={noticesDocked}>
            <div className="flex flex-col gap-3 pt-3 empty:hidden">{node}</div>
          </motion.div>
        ))}
      </AnimatePresence>
    </div>
  );
}

function turnHeldKey(reason: string): string {
  if (reason === 'handoff') return 'chatView:chat.turnHeld.handoff';
  if (reason === 'move') return 'chatView:chat.turnHeld.move';
  return 'chatView:chat.turnHeld.other';
}

/** The wait's line. A hand-off names the model it goes to, never who writes
 *  the brief, which is settled only once one is written. */
function TurnHeldLine({ reason, model }: { reason: string; model: string | null }): React.ReactElement {
  const { t } = useTranslation();
  const name = useModelName();
  const text = reason !== 'brief'
    ? t(turnHeldKey(reason))
    : model
      ? t('chatView:chat.turnHeld.brief', { model: name(model) })
      : t('chatView:chat.turnHeld.briefNoModel');
  return (
    <StatusLine glyph={<Loader size={12} className="text-(--color-accent-primary)" />}>
      {text}
    </StatusLine>
  );
}
