/**
 * A background job's live progress: a line a slot, wrapping in a narrow row,
 * a thin bar where the slot says how far along it is, a pack's own renderer
 * for a kind it draws.
 * Every field is the job's own untrusted text and is drawn as a text node,
 * never as markup. The surface around it carries the job's liveness glyph;
 * a slot that went quiet says so in muted words and loses its accent.
 */
import { Component, useContext, type ReactNode } from 'react';
import { useTranslation } from 'react-i18next';
import { AlertCircle } from 'lucide-react';
import { useLocale } from '@/hooks/useLocale';
import { useNow } from '@/hooks/useNow';
import { formatRunLength, type TFn } from '@/lib/elapsed';
import { cn } from '@/lib/utils';
import { reportCaughtError } from '@/lib/sentry';
import { fractionOf, isStale, progressParts, slotEnded, type ProgressDensity, type ProgressRecord } from '@/lib/jobProgress/records';
import {
  slotHeardAt,
  useJobProgress,
  useToolCallProgress,
  type JobProgress,
  type JobSlot,
} from '@/lib/jobProgress/store';
import { AgentLaneContext, ThreadCommandsContext } from '@/pages/ChatAgent/components/commands/threadCommandsContext';
import { progressKind } from './progressKinds';

/** The most slots a surface draws before it says how many more there are. */
const SHOWN: Readonly<Record<ProgressDensity, number>> = { regular: 3, compact: 2 };
const STALE_TICK_MS = 10_000;

/** Which slots take the rows first: those still going, then failed, then done. */
function shownRank(slot: JobSlot): number {
  if (!slotEnded(slot.record)) return 0;
  return slot.record.state === 'error' ? 1 : 2;
}

/**
 * The slots a surface draws, at most `limit`. The ones still going take the
 * rows first, the first seen of them where there are more than fit; the rows
 * left go to the slots that ended last, so a long job's finished steps never
 * hide the step it is on. They are drawn in the order first seen, which is a
 * staged job's own step order, so a slot keeps its row as others start and end.
 */
function shownSlots(slots: readonly JobSlot[], limit: number): readonly JobSlot[] {
  if (slots.length <= limit) return slots;
  const picked = new Set(
    slots
      .map((slot, index) => ({ slot, index, rank: shownRank(slot) }))
      .sort((a, b) => a.rank - b.rank || (a.rank === 0 ? a.index - b.index : b.slot.at - a.slot.at || b.index - a.index))
      .slice(0, limit)
      .map(({ slot }) => slot),
  );
  return slots.filter((slot) => picked.has(slot));
}

const BAR_WIDTH: Readonly<Record<ProgressDensity, string>> = { regular: 'w-12', compact: 'w-10' };

function Bar({ fraction, live, density }: { fraction: number; live: boolean; density: ProgressDensity }) {
  return (
    <span
      aria-hidden
      className={cn('relative h-[3px] shrink-0 overflow-hidden rounded-full bg-(--color-border-default)', BAR_WIDTH[density])}
    >
      <span
        className={cn(
          'absolute inset-y-0 left-0 rounded-full',
          live ? 'bg-(--color-accent-primary)' : 'bg-(--color-text-tertiary)',
        )}
        style={{ width: `${fraction * 100}%` }}
      />
    </span>
  );
}

/** A slot by its generic fields, which every kind carries. */
function GenericSlotLine({ record, stale, density, barColumn, quietFor, t, locale }: {
  record: ProgressRecord;
  stale: boolean;
  density: ProgressDensity;
  /** Another line drawn beside it has a bar, so one without keeps the bar's room and its words line up. */
  barColumn: boolean;
  /** How long a stale slot has been quiet, in ms. */
  quietFor: number;
  t: TFn;
  locale: string;
}) {
  const fraction = fractionOf(record);
  const { label, amount, message } = progressParts(record, locale);
  const failed = record.state === 'error';
  const finished = record.state === 'done';
  const line = [label, amount, message].filter(Boolean).join(' · ');
  // The bar and glyph hold the first line; the words wrap beside them, a part
  // at a time, so in a narrow row the count goes under the label rather than
  // being cut. Only a part wider than the whole row is cut, and the full line
  // is its title.
  return (
    <span
      className={cn('flex min-w-0 items-start gap-2', stale && 'text-(--color-text-tertiary)')}
      data-slot-state={stale ? 'stale' : (record.state ?? 'running')}
    >
      {(fraction !== null || failed || barColumn) && (
        <span className="flex h-[1lh] shrink-0 items-center gap-2">
          {fraction !== null
            ? <Bar fraction={fraction} live={!stale && !failed && !finished} density={density} />
            : barColumn && <span aria-hidden className={cn('shrink-0', BAR_WIDTH[density])} />}
          {failed && <AlertCircle aria-hidden strokeWidth={2} className="h-3 w-3 shrink-0 text-(--color-icon-danger)" />}
        </span>
      )}
      <span className="flex min-w-0 flex-1 flex-wrap gap-x-1.5" title={line || undefined}>
        {label && <span className="max-w-full truncate">{label}</span>}
        {amount && <span className="max-w-full truncate whitespace-nowrap tabular-nums">{amount}</span>}
        {message && <span className="max-w-full truncate text-(--color-text-tertiary)">{message}</span>}
        {failed && <span className="text-(--color-icon-danger)">{t('chatView:chat.progress.failed')}</span>}
        {finished && <span className="text-(--color-text-tertiary)">{t('chatView:chat.progress.done')}</span>}
        {stale && (
          <span className="whitespace-nowrap tabular-nums">
            {t('chatView:chat.progress.stale', { duration: formatRunLength(quietFor, t) })}
          </span>
        )}
      </span>
    </span>
  );
}

interface PackSlotBoundaryProps {
  kind: string;
  /** What the renderer draws from; a change to any of it tries the renderer again. */
  input: readonly unknown[];
  fallback: ReactNode;
  children: ReactNode;
}

interface PackSlotBoundaryState {
  failed: boolean;
  input: readonly unknown[] | null;
}

/**
 * A pack's renderer that throws draws the generic line in its place until its
 * input changes, when it is tried again; reported once per kind.
 */
class PackSlotBoundary extends Component<PackSlotBoundaryProps, PackSlotBoundaryState> {
  static reported = new Set<string>();
  override state: PackSlotBoundaryState = { failed: false, input: null };

  static getDerivedStateFromProps(props: PackSlotBoundaryProps, state: PackSlotBoundaryState): Partial<PackSlotBoundaryState> | null {
    const same = state.input?.length === props.input.length && props.input.every((value, i) => value === state.input?.[i]);
    return same ? null : { failed: false, input: props.input };
  }

  static getDerivedStateFromError(): Partial<PackSlotBoundaryState> {
    return { failed: true };
  }

  override componentDidCatch(error: unknown): void {
    const { kind } = this.props;
    if (PackSlotBoundary.reported.has(kind)) return;
    PackSlotBoundary.reported.add(kind);
    reportCaughtError(error, { pack: kind.slice(0, kind.indexOf('.')), pack_progress_kind: kind });
  }

  override render(): ReactNode {
    return this.state.failed ? this.props.fallback : this.props.children;
  }
}

/**
 * A job's slots at a density, or nothing for a job that ended or has none.
 * `className` sets where the block sits in its surface; `id` names it, for a
 * row that is a button to give it as its description.
 */
export function JobProgressSlots({ job, density, className, id, plain = false }: {
  job: JobProgress | undefined;
  density: ProgressDensity;
  className?: string;
  id?: string;
  /**
   * The generic line for every kind, a pack's included: for a surface that
   * is itself a control (a subagent's row is a button), where a pack's
   * renderer could put a control inside it.
   */
  plain?: boolean;
}) {
  const { t } = useTranslation();
  const locale = useLocale();
  const live = !!job && !job.ended && job.slots.some((slot) => !slotEnded(slot.record));
  const now = useNow(STALE_TICK_MS, live);
  if (!job || job.ended || !job.slots.length) return null;
  const shown = shownSlots(job.slots, SHOWN[density]);
  const more = job.slots.length - shown.length;
  const rendererOf = (kind: string) => (plain ? undefined : progressKind(kind)?.Render);
  const barColumn = shown.some((slot) => !rendererOf(slot.record.kind) && fractionOf(slot.record) !== null);
  // Spans throughout, so a row that is a button can hold it.
  return (
    <span
      className={cn(
        'flex min-w-0 flex-col gap-0.5 text-(--color-text-secondary)',
        density === 'regular' ? 'text-[0.75rem]' : 'text-[0.71875rem]',
        className,
      )}
      data-job-progress={job.commandId}
      id={id}
    >
      {shown.map((slot) => {
        const heardAt = slotHeardAt(slot);
        const stale = isStale(heardAt, slot.record, now);
        const generic = (
          <GenericSlotLine
            record={slot.record}
            stale={stale}
            density={density}
            barColumn={barColumn}
            quietFor={now - heardAt}
            t={t}
            locale={locale}
          />
        );
        const Render = rendererOf(slot.record.kind);
        // Keyed by the job and the slot's generation too: a surface that
        // moves to another job (a subagent's row, its next call), and a slot
        // removed and opened again, start a pack's renderer afresh rather
        // than carry the last one's state into a slot of the same name.
        return (
          <span key={`${job.commandId}\n${slot.key}\n${slot.gen}`} className="block min-w-0">
            {Render ? (
              <PackSlotBoundary kind={slot.record.kind} input={[job.commandId, slot.record, slot.data, stale, density]} fallback={generic}>
                <Render record={slot.record} data={slot.data} stale={stale} density={density} />
              </PackSlotBoundary>
            ) : generic}
          </span>
        );
      })}
      {more > 0 && (
        <span className="text-(--color-text-tertiary) tabular-nums">{t('chatView:chat.progress.more', { count: more })}</span>
      )}
    </span>
  );
}

/**
 * The progress of the job a tool call started, while it runs and once it is
 * handed off. The call is the chat's thread's, on the transcript's lane
 * unless `agent` names it: the lane of the transcript a call's detail was
 * found in, or a subagent's, for its row in the main transcript.
 */
export function ToolCallProgress({ toolCallId, agent, density, className, id, plain }: {
  toolCallId: string | null | undefined;
  agent?: string;
  density: ProgressDensity;
  className?: string;
  id?: string;
  /** The generic line for every kind (`JobProgressSlots`). */
  plain?: boolean;
}) {
  const threadId = useContext(ThreadCommandsContext);
  const lane = useContext(AgentLaneContext);
  const job = useToolCallProgress({ threadId, agent: agent ?? lane, toolCallId });
  return <JobProgressSlots job={job} density={density} className={className} id={id} plain={plain} />;
}

/** A command's progress by its id: the tray's and the Status panel's rows, and a pack's panel. */
export function CommandProgress({ commandId, density, className }: {
  commandId: string | null | undefined;
  density: ProgressDensity;
  className?: string;
}) {
  return <JobProgressSlots job={useJobProgress(commandId)} density={density} className={className} />;
}
