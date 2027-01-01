/**
 * Names and orders for the settings a model profile can override.
 *
 * The composer menu and the Settings matrix both render these, and a level that
 * reads "High" in one place and "high" in the other looks like two different
 * settings — so the vocabulary lives here rather than beside either surface.
 */
import type { TFunction } from 'i18next';
import type { CompactionProfileName, NativeCompactionKind } from '@/hooks/useAllModels';
import type { Speed } from '@/types/api';
import { isSubscription, type Payer } from './modelPayer';
import { formatPriceMultiple } from './taskCost';

export { EFFORT_LABELS, EFFORT_ORDER, effortLabelFor } from './effortLabels';
import { EFFORT_LABELS, EFFORT_ORDER, PERSISTENT } from './effortLabels';

/** The levels the composer's model picker lists: those it has a word for. */
export function tuningMenuLevels(efforts: readonly string[]): string[] {
  return efforts.filter((level) => EFFORT_LABELS[level]);
}

/** Cheapest first, the order every speed control lists them in. */
export const SPEEDS: readonly Speed[] = ['flex', 'standard', 'fast'];

/** What the models API says of a speed a model has beside Standard. Every
 *  field is absent where nothing states it, and then no cost is claimed. */
export interface SpeedOffer {
  /** Multiple of the standard price, or of the plan usage. */
  cost?: number;
  /** Multiple of the input price alone, where output costs the same. */
  input_cost?: number;
  /** List price in USD per million tokens at this speed. */
  pricing?: { input: number; output: number };
  /** The plan tier it needs where credits pay. */
  tier?: number;
}

/** What decides which speeds a model has: one key per speed beside Standard,
 *  absent where the model lacks it. */
export interface SpeedModel {
  flex?: SpeedOffer;
  fast?: SpeedOffer;
}

/** The model's entry for a speed; none for Standard, which every model has. */
export function speedOffer(meta: SpeedModel | null | undefined, speed: Speed): SpeedOffer | undefined {
  return speed === 'standard' ? undefined : meta?.[speed];
}

/** The speeds to choose between on a model, empty where Standard is the only one. */
export function offeredSpeeds(meta: SpeedModel | null | undefined): Speed[] {
  const offered = SPEEDS.filter((speed) => speed === 'standard' || speedOffer(meta, speed));
  return offered.length > 1 ? offered : [];
}

/** Whether credits pay for this model but the plan does not reach this speed
 *  of it, which the server then runs at Standard. */
export function speedOffPlan(
  meta: SpeedModel | null | undefined,
  speed: Speed,
  payer: string | undefined,
  tierAllows: (minTier: number) => boolean,
): boolean {
  const tier = speedOffer(meta, speed)?.tier;
  return payer === 'credits' && tier !== undefined && !tierAllows(tier);
}

/** The speed a model runs when asked for one: Standard where it lacks it. */
export function runSpeed(meta: SpeedModel | null | undefined, speed: Speed): Speed {
  return speedOffer(meta, speed) ? speed : 'standard';
}

/** What a speed costs beside Standard, in what the payer spends (plan usage,
 *  credits, or the vendor's price); undefined where the metadata does not say. */
export function speedCostText(
  t: TFunction,
  meta: SpeedModel | null | undefined,
  speed: Speed,
  payer: Payer | undefined,
  locale: string,
): string | undefined {
  const { cost, input_cost: inputCost } = speedOffer(meta, speed) ?? {};
  if (cost) {
    const spent = isSubscription(payer) ? 'speedCostUsage' : payer === 'credits' ? 'speedCostCredits' : 'speedCostPrice';
    return t(`chatView:chat.modelSelector.${spent}`, { multiple: formatPriceMultiple(cost, locale) });
  }
  // A plan does not say what a cheaper input saves of its usage.
  if (inputCost && !isSubscription(payer)) return t('chatView:chat.modelSelector.speedCostInput', { multiple: formatPriceMultiple(inputCost, locale) });
  return undefined;
}

/** Whether the composer's model picker has anything to tune on a model: a
 *  level to pick, or a speed. */
export function modelHasTuning(
  meta: (SpeedModel & { reasoning_efforts?: string[] }) | null | undefined,
  canSetSpeed = true,
): boolean {
  return tuningMenuLevels(meta?.reasoning_efforts ?? []).length > 0 || (canSetSpeed && offeredSpeeds(meta).length > 0);
}

/** Whether a model offers persistent reasoning to whoever pays for it here:
 *  it must declare it, and credits never pay for it (the server runs the
 *  Settings level there instead). */
export function offersPersistent(
  meta: { reasoning_persistent?: string } | undefined,
  payer: string | undefined,
): boolean {
  return !!meta?.reasoning_persistent && payer !== 'credits';
}

/** What each reply on screen ran, oldest first, for ``persistentClosed``. */
export function turnModelsOf<T>(
  messages: ReadonlyArray<{ role: string; turnModel?: T | null }>,
): T[] {
  return messages.flatMap((message) => (
    message.role === 'assistant' && message.turnModel ? [message.turnModel] : []
  ));
}

/** Whether ``model``'s API refuses persistent reasoning on a thread whose
 *  turns ran as ``turns`` did: a hosted model runs it only while every turn
 *  on the thread ran that model persistent. */
export function persistentClosed(
  model: string,
  meta: { reasoning_persistent?: string } | undefined,
  turns: readonly { id: string; effort?: string }[],
): boolean {
  return meta?.reasoning_persistent === 'hosted'
    && turns.some((turn) => turn.id !== model || turn.effort !== PERSISTENT);
}

/**
 * The level a model actually runs when asked for one it does not offer.
 *
 * Mirrors `clamp_reasoning_effort` in `src/llms/model_spec.py`: step down to
 * the nearest level the model honors, or up to its lowest when the request is
 * under its floor. Both the composer pill and the settings matrix name the
 * inherited level, and a label that disagrees with what the server runs is
 * worse than none.
 */
export function resolveEffort(requested: string, offered: readonly string[]): string | null {
  if (offered.length === 0) return null;
  if (offered.includes(requested)) return requested;
  const ceiling = EFFORT_ORDER.indexOf(requested);
  if (ceiling < 0) return null;
  const ladder = EFFORT_ORDER.filter((lv) => offered.includes(lv));
  const atOrBelow = ladder.filter((lv) => EFFORT_ORDER.indexOf(lv) <= ceiling);
  return atOrBelow.length > 0 ? atOrBelow[atOrBelow.length - 1] : ladder[0];
}

/** The levels an effort control lists, weakest first. A stored level the
 *  ladder no longer offers stays listed, or the setting could not be cleared. */
export function effortOptions(efforts: readonly string[], stored: string): string[] {
  return EFFORT_ORDER.filter((lv) => (efforts.includes(lv) || lv === stored) && EFFORT_LABELS[lv]);
}

/** Whether an effort control has anything to offer for this ladder. */
export function hasEffortOptions(efforts: readonly string[], stored: string): boolean {
  return effortOptions(efforts, stored).length > 0;
}

export const COMPACTION_PROFILE_ORDER: CompactionProfileName[] = [
  'aggressive',
  'moderate',
  'extended',
  'economy',
  'relaxed',
  'spacious',
  'expansive',
  'maximal',
];

export const GUIDANCE_LEVELS = ['lean', 'detailed'] as const;

export type GuidanceLevel = (typeof GUIDANCE_LEVELS)[number];

export function isGuidanceLevel(value: unknown): value is GuidanceLevel {
  return value === 'lean' || value === 'detailed';
}

/**
 * The settings a user may set per model, and per account beneath them.
 *
 * The typed twin of `PROFILE_FIELDS` in `src/llms/preferences.py`. `null` is the
 * wire value that deletes an override, so every field admits it.
 */
export interface ModelProfile {
  prompt_guidance?: GuidanceLevel | null;
  compaction_profile?: CompactionProfileName | null;
  reasoning_effort?: string | null;
  speed?: Speed | null;
  native_compaction?: boolean | null;
}

/** `digest` reads the last messages on the Background model, `thread` the whole
 *  conversation on its own. */
export type SuggestionContext = 'digest' | 'thread';

/** A speed, or the one the chat itself would run. */
export type FollowingSpeed = Speed | 'chat';

/** The account's settings: a profile's, and those it holds for every model
 *  (`ACCOUNT_FIELDS` on the Python side), which no profile sets. */
export interface AccountTuning extends ModelProfile {
  /** Summarize a long thread before the first send after a break. Absent or
   *  null is on. */
  cold_compaction?: boolean | null;
  /** What a suggested next message is predicted from. Absent or null goes by
   *  who pays for the turn. */
  suggestion_context?: SuggestionContext | null;
  /** Speed of a turn the agent wakes itself for. Absent or null is `chat`,
   *  the speed its chat runs. */
  wakeup_speed?: FollowingSpeed | null;
  /** Speed of an automation that names none. Absent or null is Standard. */
  automation_speed?: FollowingSpeed | null;
  /** Speed of work nobody waits on. Never Fast; absent or null is Standard. */
  background_speed?: Exclude<Speed, 'fast'> | null;
}

export type TuningField = keyof AccountTuning;

const ACCOUNT_FIELDS: ReadonlySet<TuningField> = new Set([
  'cold_compaction', 'suggestion_context', 'wakeup_speed', 'automation_speed', 'background_speed',
]);

/** Same order as `TUNING_FIELDS` on the Python side. */
export const TUNING_FIELDS: readonly TuningField[] = [
  'prompt_guidance',
  'compaction_profile',
  'reasoning_effort',
  'speed',
  'native_compaction',
  'cold_compaction',
  'suggestion_context',
  'wakeup_speed',
  'automation_speed',
  'background_speed',
];

/** What the server runs when neither the account nor the model declares a
 *  level. Mirrors `DEFAULT_GUIDANCE`; lean is a strict subset, so the fail-safe
 *  is the wider one. */
export const DEFAULT_GUIDANCE: GuidanceLevel = 'detailed';

/** Speed reads the same words in the composer menu, Settings and the
 *  automation form, so they resolve one vocabulary. */
export const SPEED_LABELS: Record<Speed, string> = {
  flex: 'chatView:chat.modelSelector.speedFlex',
  standard: 'chatView:chat.modelSelector.speedStandard',
  fast: 'chatView:chat.modelSelector.speedFast',
};

/** What a field falls back to when the profile is silent. Never null for the
 *  two settings that always have an answer. */
export interface InheritedTuning {
  prompt_guidance: GuidanceLevel;
  compaction_profile: string | null;
  reasoning_effort: string | null;
  /** As chosen: a model without it runs Standard (`runSpeed`). */
  speed: Speed;
  /** Null where the model's provider cannot compact for it, so there is
   *  nothing to choose. */
  native_compaction: boolean | null;
}

export interface EffectiveTuning {
  /** What this model overrides. Empty when it inherits everything. */
  profile: ModelProfile;
  /** Levels this model offers that the UI can name, weakest first. A level the
   *  vocabulary has no label for would render a blank option. */
  efforts: string[];
  /** What an untouched control resolves to: the account value (effort clamped
   *  into `efforts`), else what the model itself declares. */
  inherited: InheritedTuning;
  /** What the turn actually runs. */
  effective: InheritedTuning;
}

/** An empty string is how a cleared select reports itself, and it must read as
 *  "no value" rather than as a level nothing offers. */
function text(value: string | null | undefined): string | null {
  return typeof value === 'string' && value !== '' ? value : null;
}

/**
 * Per-model override, else the account-wide value.
 *
 * The twin of `resolve_tuning_field` in `src/llms/preferences.py`, which owns
 * this precedence for the turns this UI never starts (schedules, automations,
 * subagent role models). Presence, not truthiness: a field the profile carries
 * wins even when its value is empty, because clearing a field deletes the key
 * rather than storing a blank. The two are pinned together by
 * `__tests__/__fixtures__/tuning_precedence.json`.
 */
export function resolveTuningField<K extends TuningField>(
  account: AccountTuning,
  profile: ModelProfile,
  field: K,
): AccountTuning[K] {
  return field in profile && !ACCOUNT_FIELDS.has(field) ? (profile as AccountTuning)[field] : account[field];
}

/**
 * Every tuning field for one model, at all three layers.
 *
 * The twin of `resolve_tuning` in `src/llms/preferences.py`, which owns the
 * same precedence for the turns this UI never starts (schedules, automations,
 * subagent role models). The two are pinned together by
 * `__tests__/__fixtures__/tuning_precedence.json`. `inherited` is the extra layer the
 * server applies at resolve time rather than storing, so a control can name
 * what "Default" will actually do instead of saying only "Default".
 *
 * `pinnedGuidance` is the deployment's own `prompt.guidance`, served as
 * `system_defaults.prompt_guidance` and null on the `auto` default. It outranks
 * what the model declares, so without it a pinned deployment labels "Default"
 * with a level no turn will ever run.
 */
export function resolveTuning(
  account: AccountTuning,
  profile: ModelProfile,
  meta?: {
    reasoning_efforts?: string[];
    reasoning_effort_default?: string;
    prompt_guidance?: string;
    compaction_profile?: string;
    native_compaction?: NativeCompactionKind | null;
  } | null,
  pinnedGuidance?: string | null,
): EffectiveTuning {
  const efforts = EFFORT_ORDER.filter(
    (lv) => (meta?.reasoning_efforts ?? []).includes(lv) && EFFORT_LABELS[lv],
  );
  const declaredGuidance = isGuidanceLevel(pinnedGuidance)
    ? pinnedGuidance
    : meta?.prompt_guidance;
  const accountEffort = text(account.reasoning_effort);
  const inherited: InheritedTuning = {
    prompt_guidance:
      account.prompt_guidance ||
      (isGuidanceLevel(declaredGuidance) ? declaredGuidance : DEFAULT_GUIDANCE),
    compaction_profile: account.compaction_profile || meta?.compaction_profile || null,
    reasoning_effort: accountEffort
      ? resolveEffort(accountEffort, efforts)
      : meta?.reasoning_effort_default ?? null,
    speed: account.speed ?? 'standard',
    // Mirrors `apply_compaction`: on wherever it is offered, until someone
    // turns it off.
    native_compaction: meta?.native_compaction ? account.native_compaction ?? true : null,
  };
  const guidance = resolveTuningField(account, profile, 'prompt_guidance');
  const compaction = resolveTuningField(account, profile, 'compaction_profile');
  const effort = text(resolveTuningField(account, profile, 'reasoning_effort'));
  const speed = resolveTuningField(account, profile, 'speed');
  const native = resolveTuningField(account, profile, 'native_compaction');
  return {
    profile,
    efforts,
    inherited,
    effective: {
      prompt_guidance: guidance || inherited.prompt_guidance,
      compaction_profile: compaction || inherited.compaction_profile,
      reasoning_effort: effort ?? inherited.reasoning_effort,
      speed: speed ?? inherited.speed,
      native_compaction:
        inherited.native_compaction === null ? null : native ?? inherited.native_compaction,
    },
  };
}
