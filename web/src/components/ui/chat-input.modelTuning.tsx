import { useId, useRef, useState, type FocusEvent as ReactFocusEvent } from 'react';
import { Check, Info } from 'lucide-react';
import { useTranslation } from 'react-i18next';
import type { TFunction } from 'i18next';
import {
  Header, Menu, MenuItem, MenuSection, Text, ToggleButton, ToggleButtonGroup, type Selection,
} from 'react-aria-components';
import { MENU_ROW, MENU_SECTION, useFocusCheckedRow } from './chat-input.composerPopover';
import { InfoHint } from './info-hint';
import { Tooltip, TooltipContent, TooltipProvider, TooltipTrigger } from './tooltip';
import {
  EFFORT_LABELS, SPEED_LABELS, offeredSpeeds, offersPersistent, speedCostText, speedOffer, tuningMenuLevels,
} from '@/lib/modelTuning';
import type { Speed } from '@/types/api';
import { PERSISTENT } from '@/lib/effortLabels';
import type { ModelMetadataEntry, TaskCost } from '@/hooks/useFilteredModels';
import type { Payer } from '@/lib/modelPayer';
import { NameTag } from '@/components/model/PayerBadge';
import { TaskCostFigure, TaskCostHeading } from '@/components/model/TaskCost';
import { costBarFraction, costsRelativeTo, formatCostMultiple, paysPerToken } from '@/lib/taskCost';
import { formatTokenPrice } from '@/lib/format';
import { useLocale } from '@/hooks/useLocale';
import { cn } from '@/lib/utils';

/**
 * The thread's tuning of the current model, as the composer resolves it: the
 * reasoning level a send runs and, on a model with more than one, its speed.
 * What the model offers comes from its metadata. The model picker shows it beside the
 * model list (a pane) or under it (a strip).
 */
export interface ModelTuning {
  /** The level the composer shows and a send runs; null names none. */
  reasoningEffort: string | null;
  /** What Settings gives this model: its profile, else the account default,
   *  else the manifest default. Carries the "Default" tag, and picking it
   *  names null, so the thread follows Settings rather than pinning the same
   *  value. */
  defaultEffort: string | null;
  onReasoningEffortChange: (effort: string | null) => void;
  /** A handoff can inherit an unknown thread setting, or explicitly pin
   *  even the level that happens to be the account default today. */
  inheritLabel?: string;
  /** The speed a send runs, so one the model offers. Null while the
   *  thread's own value is not known, which checks none. */
  speed: Speed | null;
  /** Absent where no speed is kept, such as a bot or a hand-off. */
  onSpeedChange?: (speed: Speed) => void;
  /** Speeds the plan does not reach, which show but cannot be picked. */
  speedsOffPlan?: readonly Speed[];
  /** The Persistent row, offered only for the person's own thread turn: a
   *  bot or a hand-off names a level for turns nobody is there to watch.
   *  ``blocked`` says why it shows but cannot be picked. */
  persistent?: { blocked?: string };
}

const INHERIT = 'inherit';

/** What a speed trades. Each names its speed, since the strip shows them
 *  together under one mark. */
const SPEED_NOTES: Partial<Record<Speed, string>> = {
  flex: 'chatView:chat.modelSelector.speedFlexNote',
  fast: 'chatView:chat.modelSelector.speedFastNote',
};

/** What the pane and the strip both list: each level the model offers with
 *  its "Default" tag and costs, and the speeds of a model with more than one. */
function tuningRows(
  { defaultEffort, onReasoningEffortChange, speed, onSpeedChange, speedsOffPlan, reasoningEffort, inheritLabel, persistent: offered }: ModelTuning,
  meta: ModelMetadataEntry | undefined,
  payer: Payer | undefined,
  t: TFunction,
  locale: string,
) {
  const levels = tuningMenuLevels(meta?.reasoning_efforts ?? []);
  const persistent = offered && offersPersistent(meta, payer)
    ? {
      label: t(EFFORT_LABELS[PERSISTENT]),
      hint: t('chatView:chat.modelSelector.persistentHint'),
      blocked: offered.blocked,
    }
    : null;
  // An explicit pick can still be cleared on a model with no known levels.
  if (inheritLabel && (levels.length || reasoningEffort)) levels.unshift(INHERIT);
  const resetLevel = inheritLabel ? INHERIT : defaultEffort;
  const taskCost = meta?.task_cost;
  // The figure printed is a multiple of the level marked "Default", so it
  // compares this model's levels and nothing else; the bar is drawn from
  // the cross-model figure, so a short bar is cheap against every model.
  const relative = costsRelativeTo(taskCost, defaultEffort);
  const speeds = (onSpeedChange ? offeredSpeeds(meta) : []).map((id) => {
    const blocked = !!speedsOffPlan?.includes(id);
    const note = SPEED_NOTES[id];
    return {
      id,
      label: t(SPEED_LABELS[id]),
      hint: blocked ? t('chatView:chat.modelSelector.speedNeedsPlan') : speedCostText(t, meta, id, payer, locale),
      note: note && t(note),
      blocked,
    };
  });
  return {
    selectedLevel: reasoningEffort ?? (inheritLabel ? INHERIT : null),
    levels: levels.map((level) => ({
      level,
      label: level === INHERIT && inheritLabel ? inheritLabel : t(EFFORT_LABELS[level]),
      isDefault: !inheritLabel && level === defaultEffort,
      relative: relative[level],
      absolute: taskCost?.[level],
    })),
    showCosts: levels.some((level) => relative[level] || taskCost?.[level]),
    persistent,
    speeds,
    speed,
    pick: (level: string) => onReasoningEffortChange(level === resetLevel ? null : level),
  };
}

const SECTION_HEADER = 'px-2 pb-1 pt-1.5 text-xs text-(--color-text-tertiary)';

/** The chosen level's or speed's mark, beside its name. */
function ChosenCheck() {
  return <Check aria-hidden className="h-3.5 w-3.5 flex-none text-(--color-accent-primary)" />;
}

/**
 * The info mark on a menu row, whose tooltip explains the row. Not an
 * `InfoHint`: that is a button, and a menu row may hold none. So the row's own
 * keyboard focus opens it, and so does a tap on the mark, since a touch screen
 * has no hover. That tap stays off the row: asking what Fast is must not pick it.
 */
function RowNote({ focused, children }: { focused: boolean; children: string }) {
  const [open, setOpen] = useState(false);
  return (
    <>
      <Text slot="description" hidden>{children}</Text>
      <TooltipProvider delayDuration={200}>
        <Tooltip open={open || focused} onOpenChange={setOpen}>
          <TooltipTrigger asChild>
            <span
              aria-hidden
              data-slot="row-note"
              className="tap-target [--tap-target-h:2rem] [--tap-target-x:9px] flex-none text-(--color-text-quaternary) hover:text-(--color-text-primary)"
              // Radix would close it on the press that opens it here.
              onPointerDown={(e) => {
                e.preventDefault();
                e.stopPropagation();
              }}
              onPointerUp={(e) => e.stopPropagation()}
              onClick={(e) => {
                e.preventDefault();
                e.stopPropagation();
                setOpen(true);
              }}
            >
              <Info className="h-3.5 w-3.5" />
            </span>
          </TooltipTrigger>
          {/* It covers the row above, so a press on it puts it away. */}
          <TooltipContent className="max-w-72" onClick={() => setOpen(false)}>{children}</TooltipContent>
        </Tooltip>
      </TooltipProvider>
    </>
  );
}

/** A level's cost against the whole catalog, as a thin bar. */
function CostBar({ cost, range }: { cost: TaskCost | undefined; range: [number, number] | null }) {
  if (!cost) return <span aria-hidden className="w-8 flex-none" />;
  return (
    <span aria-hidden className="h-1 w-8 flex-none overflow-hidden rounded-full bg-(--color-border-default)">
      <span
        className={cn(
          'block h-full rounded-full',
          cost.measured ? 'bg-(--color-text-tertiary)' : 'bg-(--color-border-strong)',
        )}
        style={{ width: `${costBarFraction(cost.value, range) * 100}%` }}
      />
    </span>
  );
}

/** Section keys, kept apart since one menu holds both lists. */
const EFFORT = 'effort:';
const SPEED = 'speed:';

// Rows are disabled one by one (`isDisabled`): a section with a selection of
// its own keeps its own disabled set, so the menu's `disabledKeys` never
// reaches them.
const ROW = cn(MENU_ROW, 'data-disabled:opacity-50');

/**
 * The pane beside the model list: the current model's levels with what a
 * task costs at each, its speeds where it has more than one, and its API price where
 * the user pays per token. A model with nothing to tune keeps the pane, with
 * a line saying so, so the picker holds its width as the model changes.
 *
 * A react-aria menu, as the model list beside it is a grid, so each is one
 * Tab stop with its own arrow keys. A pick never closes the picker: a level
 * is a setting, not a send.
 */
export function TuningPane({ tuning, meta, payer, range, disabled = false }: {
  tuning: ModelTuning;
  meta: ModelMetadataEntry | undefined;
  payer: Payer | undefined;
  /** The catalog's cheapest and dearest figures, which the bars span. */
  range: [number, number] | null;
  disabled?: boolean;
}) {
  const { t } = useTranslation();
  const locale = useLocale();
  const menuRef = useRef<HTMLDivElement>(null);
  const noteId = useId();
  const { selectedLevel, levels, showCosts, persistent, speeds, speed, pick } = tuningRows(tuning, meta, payer, t, locale);
  const hasMenu = levels.length + speeds.length > 0;
  // Keyed on the menu being there: a pick can turn "Nothing to tune" into a
  // menu while the picker stays open, and the ref alone never changes.
  useFocusCheckedRow(menuRef, hasMenu);
  const { onSpeedChange } = tuning;
  // The picked speed's own: a speed with no price stated shows none, since
  // the standard one is not what it charges.
  const price = paysPerToken(payer) ? ((speed && speedOffer(meta, speed)) ?? meta)?.pricing : undefined;

  const onSpeed = (keys: Selection) => {
    const [key] = keys === 'all' ? [] : [...keys];
    const row = speeds.find((s) => `${SPEED}${s.id}` === key);
    if (row) onSpeedChange?.(row.id);
  };

  return (
    <div
      data-slot="tuning-pane"
      // Only as wide as its rows need. The list beside it takes the rest, so
      // the picker's own edges hold still as the model changes.
      className={cn(
        'flex flex-none flex-col border-l border-[color:var(--color-shell-divider,var(--color-border-muted))]',
        showCosts ? 'w-60' : 'w-50',
      )}
    >
      {hasMenu ? (
        <Menu
          ref={menuRef}
          aria-label={t('chatView:chat.modelSelector.reasoning')}
          aria-describedby={showCosts ? noteId : undefined}
          className="min-h-0 flex-1 overflow-y-auto p-1 outline-hidden"
        >
          {levels.length > 0 && (
            <MenuSection
              selectionMode="single"
              disallowEmptySelection
              selectedKeys={selectedLevel ? [`${EFFORT}${selectedLevel}`] : []}
              className={MENU_SECTION}
            >
              <Header className={cn(SECTION_HEADER, 'flex items-center justify-between gap-2')}>
                {t('chatView:chat.modelSelector.reasoning')}
                {/* Over the figures, which end each row at its edge. */}
                {showCosts && <TaskCostHeading note={t('chatView:chat.modelSelector.taskCostNote')} />}
              </Header>
              {/* An action, not a selection change: a thread pinned to the level
                  that has since become the default shows it checked, and picking
                  a checked row changes no selection. */}
              {levels.map((row) => (
                <MenuItem
                  key={row.level}
                  id={`${EFFORT}${row.level}`}
                  textValue={row.label}
                  onAction={() => pick(row.level)}
                  isDisabled={disabled}
                  className={ROW}
                >
                  {({ isSelected }) => (
                    <>
                      {/* The check follows the name rather than holding a column
                          at the row's end: the names stay put as the choice
                          moves, and so do the figures, which end every row. */}
                      <span className="flex min-w-0 flex-1 items-center gap-1.5">
                        <span className="truncate">{row.label}</span>
                        {isSelected && <ChosenCheck />}
                        {row.isDefault && <NameTag>{t('chatView:chat.modelSelector.defaultBadge')}</NameTag>}
                      </span>
                      {showCosts && <CostBar cost={row.absolute} range={range} />}
                      {showCosts && <TaskCostFigure cost={row.relative ?? null} className="min-w-7 text-right" />}
                    </>
                  )}
                </MenuItem>
              ))}
              {/* Beside the ladder rather than on it: it replaces a level. */}
              {persistent && (
                <MenuItem
                  id={`${EFFORT}${PERSISTENT}`}
                  textValue={persistent.label}
                  onAction={() => pick(PERSISTENT)}
                  isDisabled={disabled || !!persistent.blocked}
                  className={cn(ROW, 'rule-t mt-1 pt-1.5')}
                >
                  {({ isSelected }) => (
                    <span className="flex min-w-0 flex-1 flex-col gap-0.5">
                      <span className="flex items-center gap-1.5">
                        <span className="truncate">{persistent.label}</span>
                        {isSelected && <ChosenCheck />}
                        <span className="ml-auto flex-none text-xs text-(--color-text-tertiary)">{persistent.hint}</span>
                      </span>
                      {persistent.blocked && (
                        <span className="text-xs text-(--color-text-tertiary)">{persistent.blocked}</span>
                      )}
                    </span>
                  )}
                </MenuItem>
              )}
            </MenuSection>
          )}
          {/* Speed, on a model with more than one */}
          {speeds.length > 0 && (
            <MenuSection
              selectionMode="single"
              disallowEmptySelection
              selectedKeys={speed === null ? [] : [`${SPEED}${speed}`]}
              onSelectionChange={onSpeed}
              className={MENU_SECTION}
            >
              <Header className={SECTION_HEADER}>{t('chatView:chat.modelSelector.speed')}</Header>
              {speeds.map((row) => (
                <MenuItem
                  key={row.id}
                  id={`${SPEED}${row.id}`}
                  textValue={row.label}
                  isDisabled={disabled || row.blocked}
                  className={ROW}
                >
                  {({ isSelected, isFocusVisible }) => (
                    <span className="flex min-w-0 flex-1 items-center gap-1.5">
                      <span className="truncate">{row.label}</span>
                      {row.note && <RowNote focused={isFocusVisible}>{row.note}</RowNote>}
                      {isSelected && <ChosenCheck />}
                      {row.hint && <span className="ml-auto flex-none text-xs text-(--color-text-tertiary)">{row.hint}</span>}
                    </span>
                  )}
                </MenuItem>
              ))}
            </MenuSection>
          )}
        </Menu>
      ) : (
        <p className="flex-1 px-3 py-3 text-xs text-(--color-text-tertiary)">{t('chatView:chat.modelSelector.nothingToTune')}</p>
      )}
      {showCosts && <span id={noteId} hidden>{t('chatView:chat.modelSelector.taskCostNote')}</span>}
      {price && (
        <div className="rule-t flex flex-none flex-col gap-0.5 px-3 py-2 text-xs">
          <span className="text-(--color-text-tertiary)">{t('chatView:chat.modelSelector.apiPrice')}</span>
          <span className="tabular-nums text-(--color-text-secondary)">
            {t('chatView:chat.modelSelector.apiPriceValue', { input: formatTokenPrice(price.input, locale), output: formatTokenPrice(price.output, locale) })}
          </span>
        </div>
      )}
    </div>
  );
}

/** Tab into a segmented control lands on its checked segment, as it does in a
 *  radio group, so arrowing starts from what is set; the group itself would
 *  land on its first. */
function toCheckedSegment(e: ReactFocusEvent<HTMLElement>) {
  const group = e.currentTarget;
  if (group.contains(e.relatedTarget as Node | null)) return;
  const checked = group.querySelector<HTMLElement>('[aria-checked="true"]');
  if (checked && checked !== e.target) checked.focus();
}

const SEGMENTS = 'flex min-w-0 gap-0.5 rounded-md bg-[var(--color-shell-fill,var(--color-bg-tag))] p-0.5';
// The label truncates rather than the button, whose overflow would clip its
// touch area; that area keeps to the segment's width and short of the row below.
const SEGMENT = cn(
  'tap-target [--tap-target-w:100%] [--tap-target-h:2rem] min-w-0 flex-auto rounded px-1.5 py-1 text-xs font-medium leading-none text-(--color-text-tertiary) outline-hidden',
  'data-hovered:text-(--color-text-secondary) data-selected:bg-[var(--color-shell-fill,var(--color-bg-elevated))] data-selected:text-(--color-text-primary)',
  'data-focus-visible:outline-current data-disabled:opacity-50',
);

/**
 * The same tuning under the model list, where the picker has no room for a
 * pane beside it: segmented levels, and the speeds under them where it has
 * more than one.
 * A level's cost goes in its tooltip and its description, as the segments
 * have no room to print it.
 */
export function TuningStrip({ tuning, meta, payer, disabled = false }: {
  tuning: ModelTuning;
  meta: ModelMetadataEntry | undefined;
  payer: Payer | undefined;
  disabled?: boolean;
}) {
  const { t } = useTranslation();
  const locale = useLocale();
  const ids = useId();
  const { selectedLevel, levels, persistent, speeds, speed, pick } = tuningRows(tuning, meta, payer, t, locale);
  const { onSpeedChange, onReasoningEffortChange } = tuning;
  if (levels.length + speeds.length === 0) return null;
  const persistentOn = selectedLevel === PERSISTENT;
  const defaultLabel = levels.find((row) => row.isDefault)?.label;
  // Written out: a phone shows no tooltip to read what the picked speed costs
  // from, nor why a greyed one cannot be picked.
  const speedNote = speeds.find((row) => row.id === speed)?.hint ?? speeds.find((row) => row.blocked)?.hint;
  const notes = speeds.flatMap((row) => row.note ?? []);
  const costLine = (cost: TaskCost | undefined) => cost && t(
    cost.measured ? 'chatView:chat.modelSelector.taskCostVsDefault' : 'chatView:chat.modelSelector.taskCostVsDefaultAtMost',
    { value: formatCostMultiple(cost.value, locale) },
  );

  return (
    <div data-slot="tuning-strip" className="rule-t flex flex-none flex-col gap-1.5 px-3 py-2">
      {levels.length > 0 && (
        <>
          <div className="flex items-center justify-between gap-2 text-xs text-(--color-text-tertiary)">
            <span>{t('chatView:chat.modelSelector.reasoning')}</span>
            {defaultLabel && <span className="truncate">{t('chatView:chat.modelSelector.defaultLevel', { level: defaultLabel })}</span>}
          </div>
          {/* The group takes no focus handler of its own. */}
          <div className="contents" onFocus={toCheckedSegment}>
          <ToggleButtonGroup
            aria-label={t('chatView:chat.modelSelector.reasoning')}
            selectionMode="single"
            disallowEmptySelection
            selectedKeys={selectedLevel ? [selectedLevel] : []}
            isDisabled={disabled}
            data-slot="segmented"
            className={cn(SEGMENTS, tuning.inheritLabel && levels.length > 5 && 'grid auto-rows-[2rem] grid-cols-4')}
          >
            {levels.map((row) => {
              const line = costLine(row.relative);
              return (
                <ToggleButton
                  key={row.level}
                  id={row.level}
                  // Pressed, not selected: picking the checked level that is
                  // the default still has to clear the thread's own.
                  onPress={() => pick(row.level)}
                  aria-describedby={line ? `${ids}-${row.level}` : undefined}
                  className={SEGMENT}
                >
                  <span title={line || undefined} className="block truncate">{row.label}</span>
                  {line && <span id={`${ids}-${row.level}`} hidden>{line}</span>}
                </ToggleButton>
              );
            })}
          </ToggleButtonGroup>
          </div>
        </>
      )}
      {persistent && (
        <div className="flex items-center justify-between gap-2">
          <span className="min-w-0 text-xs text-(--color-text-tertiary)">
            {persistent.blocked ?? persistent.hint}
          </span>
          <ToggleButton
            id={PERSISTENT}
            isSelected={persistentOn}
            // Off returns the thread to the default level.
            onChange={(on) => (on ? pick(PERSISTENT) : onReasoningEffortChange(null))}
            isDisabled={disabled || (!!persistent.blocked && !persistentOn)}
            className={cn(SEGMENTS, SEGMENT, 'w-auto flex-none px-2')}
          >
            {persistent.label}
          </ToggleButton>
        </div>
      )}
      {speeds.length > 0 && (
        <div className="flex items-center justify-between gap-2">
          <span className="flex min-w-0 items-center gap-1.5 text-xs text-(--color-text-tertiary)">
            <span className="min-w-0">{[t('chatView:chat.modelSelector.speed'), speedNote].filter(Boolean).join(' · ')}</span>
            {notes.length > 0 && (
              <InfoHint name={t('chatView:chat.modelSelector.speed')} id={`${ids}-speed-notes`}>
                {notes.map((note) => <span key={note} className="block">{note}</span>)}
              </InfoHint>
            )}
          </span>
          <div className="contents" onFocus={toCheckedSegment}>
          <ToggleButtonGroup
            aria-label={t('chatView:chat.modelSelector.speed')}
            aria-describedby={notes.length > 0 ? `${ids}-speed-notes` : undefined}
            selectionMode="single"
            disallowEmptySelection
            selectedKeys={speed === null ? [] : [speed]}
            onSelectionChange={(keys) => {
              const [key] = keys;
              const row = speeds.find((s) => s.id === key);
              if (row) onSpeedChange?.(row.id);
            }}
            isDisabled={disabled}
            data-slot="segmented"
            className={cn(SEGMENTS, 'w-40 flex-none')}
          >
            {speeds.map((row) => (
              <ToggleButton
                key={row.id}
                id={row.id}
                isDisabled={disabled || row.blocked}
                aria-describedby={row.hint ? `${ids}-${row.id}` : undefined}
                className={SEGMENT}
              >
                <span title={row.hint || undefined} className="block truncate">{row.label}</span>
                {row.hint && <span id={`${ids}-${row.id}`} hidden>{row.hint}</span>}
              </ToggleButton>
            ))}
          </ToggleButtonGroup>
          </div>
        </div>
      )}
    </div>
  );
}
