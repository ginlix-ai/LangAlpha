/**
 * Names and orders for the settings a model profile can override.
 *
 * The composer menu and the Settings matrix both render these, and a level that
 * reads "High" in one place and "high" in the other looks like two different
 * settings — so the vocabulary lives here rather than beside either surface.
 */
import type { CompactionProfileName, NativeCompactionKind } from '@/hooks/useAllModels';

export { EFFORT_LABELS, EFFORT_ORDER, effortLabelFor } from './effortLabels';
import { EFFORT_LABELS, EFFORT_ORDER, PERSISTENT } from './effortLabels';

/** The levels the composer's model picker lists: those it has a word for. */
export function tuningMenuLevels(efforts: readonly string[]): string[] {
  return efforts.filter((level) => EFFORT_LABELS[level]);
}

/** What decides whether a model has a speed to pick, and what fast costs. */
interface SpeedModel {
  sdk?: string;
  fast?: { cost?: number; tier?: number };
}

/** A model with a speed to pick: a Codex one (its priority tier), or one its
 *  provider also serves faster (`fast`). */
export function offersFast(meta: SpeedModel | null | undefined): boolean {
  return meta?.sdk === 'codex' || !!meta?.fast;
}

/** How many times the standard speed's price or usage fast takes; undefined
 *  where nothing says. The priority tier spends a ChatGPT plan twice as fast. */
export function fastCost(meta: SpeedModel | null | undefined): number | undefined {
  if (meta?.fast) return meta.fast.cost;
  return meta?.sdk === 'codex' ? 2 : undefined;
}

/** Whether credits pay for this model but the plan does not reach its fast
 *  speed, which the server then runs at standard. */
export function fastOffPlan(
  meta: SpeedModel | null | undefined,
  payer: string | undefined,
  tierAllows: (minTier: number) => boolean,
): boolean {
  return payer === 'credits' && meta?.fast?.tier !== undefined && !tierAllows(meta.fast.tier);
}

/** Whether the composer's model picker has anything to tune on a model: a
 *  level to pick, or a speed. */
export function modelHasTuning(
  meta: (SpeedModel & { reasoning_efforts?: string[] }) | null | undefined,
  canSetSpeed = true,
): boolean {
  return tuningMenuLevels(meta?.reasoning_efforts ?? []).length > 0 || (canSetSpeed && offersFast(meta));
}

/**
 * The level a model actually runs when asked for one it does not offer.
 *
 * Mirrors `LLM.resolve_reasoning_effort`: step down to the nearest level the
 * model honors, or up to its lowest when the request is under its floor. Both
 * the composer pill and the settings matrix name the inherited level, and a
 * label that disagrees with what the server runs is worse than none.
 */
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
  fast_mode?: boolean | null;
  native_compaction?: boolean | null;
}

/** `digest` reads the last messages on the Background model, `thread` the whole
 *  conversation on its own. */
export type SuggestionContext = 'digest' | 'thread';

/** The account's settings: a profile's, and those it holds for every model
 *  (`ACCOUNT_FIELDS` on the Python side), which no profile sets. */
export interface AccountTuning extends ModelProfile {
  /** Summarize a long thread before the first send after a break. Absent or
   *  null is on. */
  cold_compaction?: boolean | null;
  /** What a suggested next message is predicted from. Absent or null goes by
   *  who pays for the turn. */
  suggestion_context?: SuggestionContext | null;
}

export type TuningField = keyof AccountTuning;

const ACCOUNT_FIELDS: ReadonlySet<TuningField> = new Set(['cold_compaction', 'suggestion_context']);

/** Same order as `TUNING_FIELDS` on the Python side. */
export const TUNING_FIELDS: readonly TuningField[] = [
  'prompt_guidance',
  'compaction_profile',
  'reasoning_effort',
  'fast_mode',
  'native_compaction',
  'cold_compaction',
  'suggestion_context',
];

/** What the server runs when neither the account nor the model declares a
 *  level. Mirrors `DEFAULT_GUIDANCE`; lean is a strict subset, so the fail-safe
 *  is the wider one. */
export const DEFAULT_GUIDANCE: GuidanceLevel = 'detailed';

/** Speed reads the same words in the composer menu and the settings matrix, so
 *  the two resolve one vocabulary rather than each naming the keys by hand. */
export const SPEED_LABELS: Record<'standard' | 'fast', string> = {
  standard: 'chatView:chat.modelSelector.speedStandard',
  fast: 'chatView:chat.modelSelector.speedFast',
};

/** What a field falls back to when the profile is silent. Never null for the
 *  two settings that always have an answer. */
export interface InheritedTuning {
  prompt_guidance: GuidanceLevel;
  compaction_profile: string | null;
  reasoning_effort: string | null;
  fast_mode: boolean;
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
    fast_mode: account.fast_mode ?? false,
    // Mirrors `apply_compaction`: on wherever it is offered, until someone
    // turns it off.
    native_compaction: meta?.native_compaction ? account.native_compaction ?? true : null,
  };
  const guidance = resolveTuningField(account, profile, 'prompt_guidance');
  const compaction = resolveTuningField(account, profile, 'compaction_profile');
  const effort = text(resolveTuningField(account, profile, 'reasoning_effort'));
  const fast = resolveTuningField(account, profile, 'fast_mode');
  const native = resolveTuningField(account, profile, 'native_compaction');
  return {
    profile,
    efforts,
    inherited,
    effective: {
      prompt_guidance: guidance || inherited.prompt_guidance,
      compaction_profile: compaction || inherited.compaction_profile,
      reasoning_effort: effort ?? inherited.reasoning_effort,
      fast_mode: fast ?? inherited.fast_mode,
      native_compaction:
        inherited.native_compaction === null ? null : native ?? inherited.native_compaction,
    },
  };
}
