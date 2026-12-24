/**
 * What each of the composer tray's chips shows at a density: its class, what
 * it draws, and its words for a hover and a screen reader. Pure, so the probe
 * that measures every density draws them as plain spans, and only the row
 * mounts the controls around them (`trayChips`).
 */
import type { ReactNode } from 'react';
import type { TFunction } from 'i18next';
import { useTranslation } from 'react-i18next';
import { Activity, AlarmClock, ArrowLeftRight, CornerUpLeft, Folder, Link as LinkGlyph, Terminal, Timer } from 'lucide-react';
import chatViewParts from 'virtual:packs/chatView';
import { useLocale } from '@/hooks/useLocale';
import { useNow } from '@/hooks/useNow';
import { integer, percent } from '@/lib/format';
import { KeyOwners } from '@/packs/merge';
import { BUILD_PACKS, ownerOffered, type OfferedPacks } from '@/packs/offered';
import type { PackTrayChip } from '@/packs/slots/chatView';
import { cn } from '@/lib/utils';
import type { PlanStep } from '@/types/chat';
import type { CommandRun } from '@/types/commands';
import type { WakeupList } from '@/types/wakeups';
import { subagentLabel } from '../../session/subagents/subagentStatus';
import { BotAvatar } from '../bots/BotAvatar';
import { DispatchStatusGlyph } from '../dispatchStatusUi';
import { SubagentGlyph } from '../mcp/subagentGlyph';
import { RunGlyph } from '../messageList/runCard';
import { planHeading, planProgress, stepTitle } from '../messageList/requestPlans';
import { chipLabel, chipShortLabel, nearestChipNote } from '../wakeupLabels';
import { CHIP, CHIP_BUTTON } from './chipStyle';
import { linkedThreadFallback, linkedTitle, starterName, type LinkedItem } from './linkedThreads';
import { useThreadReadings, type ThreadReadings } from './threadReadings';
import { PlanTicks, TaskGlyph } from './trayGlyphs';
import type { TrayDensity } from './trayDensity';
import type { RosterAnalyst } from './useAnalystRoster';
import type { PackChipId, TrayChipId, TrayContents, TrayTasks } from './useTrayContents';

/**
 * The widest a chip's own words run at each density: a lone subagent's or
 * Analyst's name, the plan's title. Below that, a chip with words to give
 * (`min-w-0`) truncates them rather than push the row past its edge, once
 * every chip that can move has.
 */
const LABEL_MAX: Readonly<Record<TrayDensity, string>> = {
  full: 'max-w-64',
  compact: 'max-w-40',
  tight: 'max-w-24',
};

/** What a chip shows at one density. */
export interface ChipFace {
  /**
   * The control the row mounts around it: none for a line that only says
   * what runs (`status`), a button that opens the one thing it names
   * (`button`), or a button opening a list (`list`). Decided here, beside
   * what it draws, so the probe measures the shape the row mounts.
   */
  kind: 'status' | 'button' | 'list';
  /** The chip's whole class, which the row and the probe both draw it with. */
  className: string;
  content: ReactNode;
  title?: string;
  /** Its accessible name, where what it draws does not say it all. */
  name?: string;
}

/** What the faces read beyond a chip's own entry, read once per tray for its row and its probe. */
export interface FaceContext {
  t: TFunction;
  locale: string;
  now: number;
  readings: ThreadReadings;
}

export function useFaceContext(): FaceContext {
  const { t } = useTranslation();
  const locale = useLocale();
  const now = useNow();
  const readings = useThreadReadings();
  return { t, locale, now, readings };
}

/**
 * What base's own faces read beyond a pack's: how far along the one command
 * running is, in whole percent, when it says. The tray's line reads it from
 * the job progress store itself, so a tick re-renders that line and not the
 * chat the tray's contents are built in.
 */
export interface BaseFaceContext extends FaceContext {
  commandPercent?: number | null;
}

export type FaceOf<K extends TrayChipId> = (value: NonNullable<TrayContents[K]>, density: TrayDensity, ctx: FaceContext) => ChipFace;

type BaseChipId = Exclude<TrayChipId, PackChipId>;
type BaseFaceOf<K extends BaseChipId> = (value: NonNullable<TrayContents[K]>, density: TrayDensity, ctx: BaseFaceContext) => ChipFace;

const BASE_FACES: { [K in BaseChipId]: BaseFaceOf<K> } = {
  plan: planFace,
  wakeups: wakeupsFace,
  commands: commandsFace,
  tasks: tasksFace,
  analysts: analystsFace,
  reportBack: (label, density) => statusFace(label, density),
  linked: linkedFace,
};

/** The chips the selected packs draw, by entry; two packs drawing one fails at load. */
function mergePackChips() {
  const owners = new KeyOwners('tray chips');
  const chips: Partial<Record<PackChipId, PackTrayChip<PackChipId>>> = {};
  const packs = new Map<string, string>();
  for (const { pack, part } of chatViewParts) {
    for (const [id, chip] of Object.entries(part.chips ?? {}) as [PackChipId, PackTrayChip<PackChipId> | undefined][]) {
      if (!chip) continue;
      owners.claim(id, pack);
      chips[id] = chip;
      packs.set(id, pack);
    }
  }
  return { chips, packs };
}

const { chips: PACK_CHIPS, packs: CHIP_PACKS } = mergePackChips();

function isPackChip(id: TrayChipId): id is PackChipId {
  return !Object.hasOwn(BASE_FACES, id);
}

/** Whether the row draws a chip for this entry: every base chip, and a pack's where one draws it and the server runs that pack. */
export function drawsChip(id: TrayChipId, offered: OfferedPacks = BUILD_PACKS): boolean {
  return !isPackChip(id) || (!!PACK_CHIPS[id] && ownerOffered(CHIP_PACKS.get(id), offered));
}

/** The control a pack's chip mounts around its face, if it names one. */
export function packChipControl(id: TrayChipId): PackTrayChip<PackChipId>['Chip'] {
  return isPackChip(id) ? PACK_CHIPS[id]?.Chip : undefined;
}

/** A chip's face at `density`. Only for a chip the row draws (`drawsChip`). */
export function chipFace<K extends TrayChipId>(id: K, value: NonNullable<TrayContents[K]>, density: TrayDensity, ctx: BaseFaceContext): ChipFace {
  if (isPackChip(id)) {
    const chip = PACK_CHIPS[id];
    if (!chip) throw new Error(`no pack draws the "${id}" chip`);
    return chip.face(value as NonNullable<TrayContents[PackChipId]>, density, ctx);
  }
  return (BASE_FACES[id as BaseChipId] as FaceOf<K>)(value, density, ctx);
}

/** A list chip's face: a spinner while any of it works, its icon, its words. */
function listFace({ label, name, icon, title, working }: {
  label: string;
  /** The whole count when the label is the short one (`2 tasks · 1 running`). */
  name?: string;
  icon?: ReactNode;
  title?: string;
  working: boolean;
}): ChipFace {
  return {
    kind: 'list',
    className: CHIP_BUTTON,
    title: title ?? name,
    name,
    content: (
      <>
        {working && <RunGlyph kind="live" />}
        {icon}
        <span className="tabular-nums">{label}</span>
      </>
    ),
  };
}

/** A list chip that counts what it lists: its words while there is room, an
 *  icon and the bare number when tight, the count in full in its name. */
export function countListFace({ count, label, name, icon, working }: {
  count: number;
  label: string;
  name: string;
  icon: ReactNode;
  working: boolean;
}, density: TrayDensity, locale: string): ChipFace {
  const tight = density === 'tight';
  return listFace({ label: tight ? integer(count, locale) : label, name, icon: tight && icon, working });
}

/** A chip standing for one thing it opens: a glyph and its name, cut short of room. */
function loneRowFace({ glyph, label, title }: { glyph: ReactNode; label: string; title?: string }, density: TrayDensity): ChipFace {
  return {
    kind: 'button',
    className: cn(CHIP_BUTTON, 'min-w-0'),
    title,
    content: (
      <>
        {glyph}
        <span className={cn('min-w-0 truncate', LABEL_MAX[density])}>{label}</span>
      </>
    ),
  };
}

/** A chip that only says what is running, with no control. */
export function statusFace(label: string, density: TrayDensity): ChipFace {
  return {
    kind: 'status',
    className: cn(CHIP, 'min-w-0'),
    title: density === 'full' ? undefined : label,
    content: (
      <>
        <RunGlyph kind="live" />
        <span className={cn('min-w-0 truncate', density !== 'full' && LABEL_MAX[density])}>{label}</span>
      </>
    ),
  };
}

/** The way to the Status panel, counting the chips moved into it. */
export function openStatusFace(more: number, { t, locale }: Pick<FaceContext, 't' | 'locale'>): ChipFace {
  const label = more > 0 ? t('chatView:chat.status.openPanelMore', { count: more }) : t('chatView:chat.status.openPanel');
  return {
    kind: 'button',
    className: cn(CHIP_BUTTON, 'shrink-0 gap-1 px-1.5'),
    title: label,
    name: label,
    content: (
      <>
        <Activity aria-hidden="true" className="h-3 w-3 shrink-0" />
        {more > 0 && <span aria-hidden="true" className="tabular-nums">+{integer(more, locale)}</span>}
      </>
    ),
  };
}

function planFace(steps: PlanStep[], density: TrayDensity, { t }: FaceContext): ChipFace {
  // The chip stands only while a step is left, so one is current.
  const { current: shown, total } = planProgress(steps);
  const title = stepTitle(steps[shown], shown);
  const tight = density === 'tight';
  return {
    kind: 'list',
    // Sized from 8rem, not its title: short of room the plan gives up its
    // width before any other chip does. Tight, the title is gone and only the
    // ticks can give: a grid whose last column may close, so the glyph and
    // the step count hold and the bars clip after them.
    className: cn(
      CHIP_BUTTON,
      'max-w-max flex-[1_1_8rem]',
      tight ? 'inline-grid grid-cols-[auto_auto_minmax(0,max-content)]' : 'min-w-0',
    ),
    title,
    content: (
      <>
        <RunGlyph kind="live" />
        {/* Tight, the title is only read: the same live region in every
            density, so a change of density announces nothing. */}
        <span
          role="status"
          aria-live="polite"
          className={cn(
            'min-w-0 truncate text-(--color-text-secondary)',
            density === 'full' ? LABEL_MAX.full : density === 'compact' ? 'max-w-32' : 'sr-only',
          )}
        >
          {title}
        </span>
        <span className="sr-only">{t('chatView:chat.plan.heading', { progress: planHeading(steps, 'live', t) })}</span>
        {tight && (
          <span aria-hidden="true" className="shrink-0 tabular-nums text-(--color-text-secondary)">
            {shown + 1}/{total}
          </span>
        )}
        <PlanTicks steps={steps} clip={tight} />
      </>
    ),
  };
}

/**
 * The wakeups the agent set in this thread: how many are pending and when the
 * next fires. The one nearest going off says how far it still has to go, in
 * its kind's words, at what the thread reads live (`threadReadings`).
 */
function wakeupsFace(list: WakeupList, density: TrayDensity, { t, locale, now, readings }: FaceContext): ChipFace {
  const nearest = nearestChipNote(list.items, readings, t, locale);
  const away = nearest?.text;
  const withDistance = (label: string) => (away ? `${label} · ${away}` : label);
  const short = chipShortLabel(list.items, t, locale, now, list.userTimezone);
  // Short of room the distance stays, being what moves; the count and the next
  // time stay in the name and the title.
  const label = density === 'full' ? withDistance(short)
    : density === 'compact' ? (away ?? short)
      : nearest ? nearest.short : integer(list.items.length, locale);
  const name = withDistance(chipLabel(list.items, t, locale, now, list.userTimezone));
  const title = t('chatView:chat.wakeups.chipTitle');
  return listFace({
    label,
    name,
    icon: <AlarmClock aria-hidden="true" className="h-3 w-3 shrink-0" />,
    title: density === 'full' ? title : `${name}\n${title}`,
    working: false,
  });
}

/** The commands still running in the background, and how far along one is when it runs alone and says. */
function commandsFace(rows: CommandRun[], density: TrayDensity, { t, locale, commandPercent }: BaseFaceContext): ChipFace {
  const icon = <Terminal aria-hidden="true" className="h-3 w-3 shrink-0" />;
  const count = rows.length;
  if (count === 1 && commandPercent != null) {
    const shown = percent(commandPercent / 100, locale);
    return listFace({
      label: density === 'tight' ? shown : t('chatView:chat.tray.commandsPercent', { count, percent: shown }),
      name: t('chatView:chat.commands.chipPercent', { count, percent: shown }),
      icon: density === 'tight' && icon,
      working: true,
    });
  }
  return countListFace({
    count,
    label: t('chatView:chat.tray.commands', { count }),
    name: t('chatView:chat.commands.chip', { count }),
    icon,
    working: true,
  }, density, locale);
}

function tasksFace({ rows, unnamedRunning }: TrayTasks, density: TrayDensity, { t, locale }: FaceContext): ChipFace {
  // Running, but nothing the roster names.
  if (rows.length === 0) return statusFace(t('chatView:chat.backgroundTasksRunning'), density);
  // A lone task the chip opens, unless it also spins for a task it cannot name.
  if (rows.length === 1 && !unnamedRunning) {
    const [lone] = rows;
    const label = subagentLabel(lone);
    return loneRowFace({ glyph: <TaskGlyph row={lone} />, label, title: label }, density);
  }
  const running = rows.filter((row) => row.running).length;
  const count = t('chatView:chat.tray.tasks', { count: rows.length });
  return countListFace({
    count: rows.length,
    label: count,
    name: running > 0 ? t('chatView:chat.tray.tasksRunning', { count: rows.length, running }) : count,
    icon: <SubagentGlyph type={undefined} className="h-3 w-3 shrink-0" />,
    working: running > 0 || unnamedRunning,
  }, density, locale);
}

function analystsFace(threads: RosterAnalyst[], density: TrayDensity, { t, locale }: FaceContext): ChipFace {
  if (threads.length === 1) {
    const [thread] = threads;
    const name = thread.workspaceName || thread.title;
    const label = thread.running
      ? t('agents.tray.waitingOn', { name: name ?? t('agents.tray.analysts', { count: 1 }) })
      : (name ?? t('agents.tray.analysts', { count: 1 }));
    const glyph = thread.running ? <RunGlyph kind="live" /> : thread.status && <DispatchStatusGlyph status={thread.status} />;
    return loneRowFace({ glyph, label, title: thread.title ?? undefined }, density);
  }
  const running = threads.filter((thread) => thread.running).length;
  const count = t('agents.tray.analysts', { count: threads.length });
  return countListFace({
    count: threads.length,
    label: count,
    name: running > 0 ? t('agents.tray.analystsRunning', { count: threads.length, running }) : count,
    icon: <Folder aria-hidden="true" className="h-3 w-3 shrink-0" />,
    working: running > 0,
  }, density, locale);
}

const GLYPH = 'h-3 w-3 shrink-0';

/** One link as a chip names it: the way it is tied here, then who it is. */
function linkedLabel(item: LinkedItem, t: TFunction): { glyph: ReactNode; label: string } {
  switch (item.kind) {
    case 'startedBy': {
      // A bot that handed the work off shows its face, as its messages do.
      const glyph = item.bot
        ? <BotAvatar name={item.bot.name} look={item.bot.look} size={14} />
        : <CornerUpLeft aria-hidden="true" className={GLYPH} />;
      const starter = starterName(item, t);
      if (starter) return { glyph, label: t('chatView:chat.tray.linkedFrom', { name: starter }) };
      return { glyph, label: item.title ?? linkedThreadFallback(item, t) };
    }
    case 'messaged':
      // A bot's conversation shows the bot's face, as its messages do.
      return {
        glyph: item.bot
          ? <BotAvatar name={item.bot.name} look={item.bot.look} size={14} />
          : <ArrowLeftRight aria-hidden="true" className={GLYPH} />,
        label: linkedTitle(item) ?? linkedThreadFallback(item, t),
      };
    case 'startedByAutomation':
      return { glyph: <Timer aria-hidden="true" className={GLYPH} />, label: item.name ?? t('chatView:chat.provenance.automation') };
    case 'reports':
      return { glyph: <Timer aria-hidden="true" className={GLYPH} />, label: item.name };
  }
}

/** The threads and automations this one is tied to: a lone link by its name, several as a count. */
function linkedFace(items: LinkedItem[], density: TrayDensity, { t, locale }: FaceContext): ChipFace {
  if (items.length === 1) {
    const { glyph, label } = linkedLabel(items[0], t);
    return loneRowFace({ glyph, label, title: label }, density);
  }
  const count = t('chatView:chat.tray.linked', { count: items.length });
  return countListFace({
    count: items.length,
    label: count,
    name: count,
    icon: <LinkGlyph aria-hidden="true" className={GLYPH} />,
    working: false,
  }, density, locale);
}
