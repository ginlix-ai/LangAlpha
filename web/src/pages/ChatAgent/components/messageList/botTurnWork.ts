import { localDayStart } from '@/lib/format';
import type { PlanStep } from '@/types/chat';
import type { QuietEnd } from '../../session/wakeupEvents';
import type { BotTurnInfo } from '../bots/botTurn';
import type { ListEntry } from './agentMessageRuns';
import { isReportRow, reportOf, reportShape, type ReportMessage } from './messagePredicates';
import type { QuietPlanItem } from './quietChecks';
import type { ShownPlan } from './requestPlans';
import { messageTimeMs, type ProjectedMessage, type TurnSpan } from './turnProjection';
import type { FoldState } from './types';

/** What the list knows of one backend turn's fold. */
export interface TurnFoldInfo {
  /** Index into the visible list of the turn's FIRST assistant bubble: the row
   *  goes immediately above it, below the message that asked for the turn. */
  rowPos: number;
  startedAt: number;
  completedAt?: number;
  isLive: boolean;
  /** Nothing stands for the turn once folded, so it settles to `process`. */
  noAnswer: boolean;
  /** A wake turn that ended quietly: its closing line stands as its answer. */
  quietEnd: QuietEnd | null;
  /** The turn has process or commentary to fold away. One that ran here with
   *  none keeps the row it worked under, as a label. */
  foldable: boolean;
  /** The turn's opening message was sent from this view. */
  sentHere: boolean;
}

type TurnFoldFacts = Pick<TurnFoldInfo, 'isLive' | 'foldable' | 'noAnswer'>;

/** How a turn of a bot's chat draws: shut while it runs and after, open on
 *  request. Every turn, with a fold row or without, since a bot's chat draws
 *  none and opens the work from the turn's line instead, or while it runs
 *  from its live bubble, where it then draws as a running thread's turn. */
export function botFoldOf(info: TurnFoldFacts | undefined, running: boolean, expanded: boolean): FoldState {
  if (info ? info.isLive : running) return expanded ? 'live' : 'quiet';
  if (info && !info.foldable) return 'unfolded';
  return expanded ? 'expanded' : 'collapsed';
}

/** How a turn of an ordinary thread draws: a bubble only ever folds when its
 *  turn shows the row that unfolds it. A turn with no fold row (no
 *  initiating message) keeps the verbose shape rather than hiding prose
 *  behind nothing, as does a settled turn with nothing to fold. */
export function threadFoldOf(info: TurnFoldFacts | undefined, expanded: boolean): FoldState {
  if (!info) return 'unfolded';
  if (info.isLive) return 'live';
  if (!info.foldable) return 'unfolded';
  return expanded ? 'expanded' : info.noAnswer ? 'process' : 'collapsed';
}

/** A hand-off's or a background task's report row. In a bot's chat it is
 *  working, not news: the bot's own message says the result and the
 *  hand-off's chip turns to done, so the row sits with the turn's work. A
 *  hand-off's "see the report" link that finds it shut opens the thread
 *  instead. */
export function foldsReport(message: ReportMessage): boolean {
  if (!reportShape(message)) return false;
  const kind = reportOf(message)?.kind;
  return kind === 'analyst_report' || kind === 'task_report';
}

/** The plan a row draws under it: a request's, under the message that asked
 *  for it. A report draws one only where it began its own turn (a box). */
export function planUnder(message: ReportMessage & { id?: unknown }, plans: ReadonlyMap<string, ShownPlan> | undefined): ShownPlan | undefined {
  if (!plans || (message.role as string) === 'notification' || reportShape(message) === 'line') return undefined;
  return plans.get(message.id as string);
}

/**
 * A row that stands in a turn that draws nothing (`ConversationVoice.unposted`),
 * in either kind of chat: the person's own (a steer still waiting on a turn
 * that has said nothing is theirs to see), a call from a shared thread, whose
 * answer went there, beside the note of where it answered, and another
 * agent's message, begun with or taken in, which the reader sees whatever
 * the bot made of it. The turn's own prose stays work all the same.
 */
export function standsInQuietTurn(message: ReportMessage): boolean {
  if (message.role !== 'user') return false;
  const kind = isReportRow(message) ? reportOf(message)?.kind : undefined;
  return kind === undefined || kind === 'mention' || kind === 'agent_message';
}

/** How the list draws one turn. */
export interface TurnView {
  /** How its bubbles draw (`botFoldOf`, `threadFoldOf`). */
  fold: FoldState;
  /** The reader opened it: its fold in a thread, its work in a bot's chat. */
  open: boolean;
  /** What the list knows of its fold, where it has one. */
  info: TurnFoldInfo | undefined;
  /** The fold row a thread draws above the turn's first reply. A bot's chat
   *  draws none. */
  row: TurnFoldInfo | undefined;
  /** What its tail's foot reads in a bot's chat; null elsewhere. The same
   *  object while it says the same (`BotTurnCache`). */
  botTurn: BotTurnInfo | null;
}

/** How the list draws its turns, asked the same way in either kind of chat. */
export interface TurnPlan {
  /** A bot's chat, which keeps each turn's work shut until its foot opens it. */
  bot: boolean;
  view: (turn: number | null) => TurnView;
  /** The settled turns that draw nothing (`ConversationVoice.unposted`),
   *  which the list leaves out in either kind of chat, but for the rows that
   *  stand in them (`standsInQuietTurn`). In a thread these are only the
   *  turns the server stamped (`threadVoice`). */
  leftOut: ReadonlySet<number>;
}

export interface TurnPlanInput {
  bot: boolean;
  visible: readonly ProjectedMessage[];
  spans: ReadonlyMap<number, TurnSpan>;
  folds: ReadonlyMap<number, TurnFoldInfo>;
  /** The turns the reader opened. */
  expanded: ReadonlySet<number>;
  /** The turns drawn running. */
  running: ReadonlySet<number>;
  /** The notices drawn above a row, by the row's index. */
  heads: { has(index: number): boolean };
  plans?: ReadonlyMap<string, ShownPlan>;
  /** `ConversationVoice.unposted` and `.silentTurns`. */
  unposted: ReadonlySet<number>;
  silentTurns: ReadonlySet<number>;
  newestTurn: number;
  /** The plan of the request the running turn works on. */
  currentSteps?: readonly PlanStep[];
  /** What the running turn is doing now (`liveActivityKey`). */
  currentActivity?: string | null;
  waitingOnReader: boolean;
  onToggleWork?: (turnIndex: number) => void;
}

/** The foot of a reply that has no turn: nothing to open, no line. */
const TURNLESS: BotTurnInfo = { planSteps: 0, hasWork: false, workOpen: false, latestTurn: false, waitingOnReader: false };

const THREAD_TURNLESS: TurnView = { fold: threadFoldOf(undefined, false), open: false, info: undefined, row: undefined, botTurn: null };
const BOT_TURNLESS: TurnView = { fold: botFoldOf(undefined, false, false), open: false, info: undefined, row: undefined, botTurn: TURNLESS };

function sameInfo(a: BotTurnInfo, b: BotTurnInfo): boolean {
  const keys = Object.keys(b) as (keyof BotTurnInfo)[];
  return keys.length === Object.keys(a).length && keys.every((key) => a[key] === b[key]);
}

/**
 * Keeps each turn's foot the same object while it says the same, so a turn's
 * tail, which is memoised, does not draw again for a frame streamed into
 * another turn.
 */
export class BotTurnCache {
  private readonly byTurn = new Map<number, BotTurnInfo>();

  keep(turn: number, next: BotTurnInfo): BotTurnInfo {
    const prev = this.byTurn.get(turn);
    if (prev && sameInfo(prev, next)) return prev;
    this.byTurn.set(turn, next);
    return next;
  }
}

/**
 * How the list draws each turn. A thread folds a turn under its row. A bot's
 * chat keeps each turn's work shut under its foot: what its fold puts away,
 * and every row's notices above it, plan under it and folded report
 * (`foldsReport`), which the list draws shut with the turn. A turn has work
 * to open when any of that is there; one the list has no fold for has its
 * work drawn shut (`botFoldOf`), so it counts as having some. A turn left
 * out has none, and the newest turn not left out shows its line without a
 * hover. Views are made as the list asks for them, so a thread pays only for
 * the turns it draws.
 */
export function planTurns(input: TurnPlanInput, kept?: BotTurnCache): TurnPlan {
  const { bot, visible, spans, folds, expanded, running, heads, plans, unposted, silentTurns, newestTurn, currentSteps, currentActivity, waitingOnReader, onToggleWork } = input;
  const views = new Map<number, TurnView>();
  const leftOut = new Set([...unposted].filter((turn) => !running.has(turn)));
  if (!bot) {
    return {
      bot,
      leftOut,
      view: (turn) => {
        if (turn === null) return THREAD_TURNLESS;
        let view = views.get(turn);
        if (!view) {
          const info = folds.get(turn);
          view = { fold: threadFoldOf(info, expanded.has(turn)), open: expanded.has(turn), info, row: info, botTurn: null };
          views.set(turn, view);
        }
        return view;
      },
    };
  }

  const shutWork = new Set<number>();
  for (let at = 0; at < visible.length; at++) {
    const { message, turnIndex } = visible[at];
    if (turnIndex !== null && (heads.has(at) || foldsReport(message) || planUnder(message, plans))) shutWork.add(turnIndex);
  }
  let latest = leftOut.has(newestTurn) ? -1 : newestTurn;
  if (latest === -1) {
    for (const turn of spans.keys()) if (turn < newestTurn && turn > latest && !leftOut.has(turn)) latest = turn;
  }

  return {
    bot,
    leftOut,
    view: (turn) => {
      if (turn === null) return BOT_TURNLESS;
      let view = views.get(turn);
      if (view) return view;
      const info = folds.get(turn);
      const open = expanded.has(turn);
      const span = spans.get(turn);
      let botTurn: BotTurnInfo | null = null;
      if (span) {
        const openerId = span.opener === null ? undefined : visible[span.opener].message.id as string;
        const newest = turn === newestTurn;
        const next: BotTurnInfo = {
          workStartedAt: info?.startedAt,
          planSteps: (openerId === undefined ? undefined : plans?.get(openerId))?.steps.length ?? 0,
          liveSteps: newest ? currentSteps : undefined,
          liveActivity: newest ? currentActivity ?? undefined : undefined,
          hasWork: !leftOut.has(turn) && (!info || info.foldable || shutWork.has(turn)),
          workOpen: open,
          onToggleWork,
          latestTurn: turn === latest,
          waitingOnReader: newest && waitingOnReader,
          silent: silentTurns.has(turn),
        };
        botTurn = kept ? kept.keep(turn, next) : next;
      }
      view = { fold: botFoldOf(info, running.has(turn), open), open, info, row: undefined, botTurn };
      views.set(turn, view);
      return view;
    },
  };
}

/** Housekeeping a bot's chat leaves out: a run of quiet checks, and a
 *  compaction's divider between turns. A wakeup and an automated message
 *  are not. */
function isHousekeeping(item: QuietPlanItem, visible: readonly ProjectedMessage[]): boolean {
  if (item.kind === 'quiet') return true;
  const { message } = visible[item.index];
  return (message.role as string) === 'notification' && !message.wakeup && !message.labelKey;
}

/** What the rows of a bot's chat read beyond the planned entries. */
export interface BotRowFacts {
  /** The turns that draw nothing (`ConversationVoice.unposted`). */
  unposted: ReadonlySet<number>;
  /** Of those, the turns that have settled, which the chat leaves out
   *  (`TurnPlan.leftOut`). */
  leftOut: ReadonlySet<number>;
  /** Per visible entry, whether it is its turn's last bubble. */
  tails: readonly boolean[];
  /** The same settlement time the reply footer shows, even on a split turn. */
  turnEnds?: ReadonlyMap<number, number>;
  /** Whether a bubble holds a block its turn keeps whole (`RETAINED_TYPES`,
   *  an ask card). */
  retains: (at: number) => boolean;
  /** Whether a row draws anything: a bubble its folded turn leaves empty
   *  (`isFoldedAway`) draws only what is open beside it. */
  draws: (at: number) => boolean;
}

/** A pause this long, or a new local day, starts a new group under a time. */
export const BOT_TIME_GAP_MS = 5 * 60_000;

export interface ListRow {
  entry: ListEntry;
  dividerAt: number | null;
}

/**
 * A bot's chat groups messages until a pause or a change of local day.
 * Housekeeping is left out, and so is
 * a turn that draws nothing (`ConversationVoice.unposted`), which nobody
 * asked for and which says nothing: no foot, and of its rows only the blocks
 * it keeps whole and those that stand in it (`standsInQuietTurn`), such as
 * another agent's message that began it. While it runs its last bubble
 * stays, to carry the live bubble, which leaves with it. Once such a turn
 * posts it draws as any turn. Its prose is not reachable from the chat, as a
 * quiet check's is not.
 *
 * A row that draws nothing keeps its place, so its bubble stays mounted for
 * when its turn opens, but starts no group and is not counted.
 *
 * `counted` holds the ids of the messages the rows draw once every turn has
 * settled: the rows drawn less those kept only for a live bubble.
 */
export function planBotRows(
  entries: readonly ListEntry[],
  items: readonly QuietPlanItem[],
  visible: readonly ProjectedMessage[],
  { unposted, leftOut, tails, turnEnds, retains, draws }: BotRowFacts,
): { rows: ListRow[]; counted: ReadonlySet<string> } {
  const rows: ListRow[] = [];
  const counted = new Set<string>();
  let previous: number | undefined;
  for (const entry of entries) {
    const item = items[entry.item];
    if (isHousekeeping(item, visible)) continue;
    let dividerAt: number | null = null;
    if (item.kind === 'entry') {
      const { message, turnIndex } = visible[item.index];
      let forLive = false;
      if (turnIndex !== null && unposted.has(turnIndex) && !standsInQuietTurn(message)) {
        if (message.role !== 'assistant') continue;
        if (!retains(item.index)) {
          if (leftOut.has(turnIndex) || !tails[item.index]) continue;
          forLive = true;
        }
      }
      if (!draws(item.index)) {
        rows.push({ entry, dividerAt });
        continue;
      }
      if (!forLive && typeof message.id === 'string') counted.add(message.id);
      // Replay opens a reply with its question's timestamp. Use the
      // completion time when available, as the reply's footer does.
      const end = turnIndex !== null && tails[item.index] ? turnEnds?.get(turnIndex) : undefined;
      const ms = end ?? (message.timestampEstimated ? undefined : messageTimeMs(message.timestamp));
      // A hidden continuation can put the reply's completion above an older steer.
      if (ms !== undefined && (previous === undefined || ms > previous)) {
        if (previous === undefined || ms - previous >= BOT_TIME_GAP_MS || localDayStart(ms) !== localDayStart(previous)) {
          dividerAt = ms;
        }
        previous = ms;
      }
    }
    rows.push({ entry, dividerAt });
  }
  return { rows, counted };
}
