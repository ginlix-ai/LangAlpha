/**
 * Choosing a computer's size: a named size to start from, then its CPU,
 * memory and disk, each on a dial of the values the provider runs. The names
 * are shortcuts, so moving a dial off one leaves none picked rather than
 * asking the user to choose "Custom" first.
 */
import { useId, type CSSProperties, type Dispatch, type SetStateAction } from 'react';
import { useTranslation } from 'react-i18next';

import { SegmentedControl } from '@/components/ui/segmented-control';
import { useLocale } from '@/hooks/useLocale';
import { createFormatter, integer, oneDecimal } from '@/lib/format';
import type { ComputerCreditRate, ComputerRunningCost, ComputerSize, ComputerSizeId, ComputerSizeRange, ResourceTier, WorkspaceQuota } from '@/types/api';

import type { MachinePart } from './machineArt/HostedMachine';
import { AUTOMATIC, SlotNote } from './tierRadioGroup';
import { TIER_ORDER, countedTier, isTierBlocked, sizeBlockReason, sizeOf, tierCapacity, tierLabel, type TierOffer, type Translate } from './tierUi';
import './specPicker.css';

export function sameSpec(a: ComputerSize, b: ComputerSize): boolean {
  return a.cpu === b.cpu && a.memory_gib === b.memory_gib && a.disk_gib === b.disk_gib;
}

/** The named size these numbers are, or null for a size of the user's own. */
export function tierOfSpec(offer: TierOffer, spec: ComputerSize): ResourceTier | null {
  return offer.tiers.find((id) => {
    const s = sizeOf(offer.specs, id);
    return s && sameSpec(s, spec);
  }) ?? null;
}

/** Whether every number of `spec` is one the provider runs. */
export function specInRange(sizes: ComputerSizeRange, spec: ComputerSize): boolean {
  return sizes.cpu.includes(spec.cpu) && sizes.memory_gib.includes(spec.memory_gib) && sizes.disk_gib.includes(spec.disk_gib);
}

/** What a size is called: its name, or "Custom". */
export function specName(t: Translate, offer: TierOffer, spec: ComputerSize): string {
  const tier = tierOfSpec(offer, spec);
  return tier ? tierLabel(t, tier) : t('computers:computer.spec.custom', 'Custom');
}

/** A refusal of the size form, said beside its buttons: the form fills its
 *  panel, so a line more in the body would push it out of sight. */
export function SizeRefusal({ id, children }: { id?: string; children: string }) {
  return <p id={id} role="alert" className="spec-refusal">{children}</p>;
}

const twoDigits = createFormatter({ maximumSignificantDigits: 2 });
const threeDigits = createFormatter({ maximumSignificantDigits: 3 });

/** Credits an hour of running at `spec` uses, the most where it goes by use, or null where the server gave no rate. */
export function creditsPerHour(rate: ComputerCreditRate | null | undefined, spec: ComputerSize): number | null {
  if (!rate) return null;
  const paidDisk = Math.max(0, spec.disk_gib - rate.free_disk_gib);
  return rate.per_vcpu * spec.cpu + rate.per_memory_gib * spec.memory_gib + rate.per_disk_gib * paidDisk;
}

/** A value it leaves, struck out, and told as such where a line through it is not heard. */
function Was({ children }: { children: string }) {
  const { t } = useTranslation();
  return <><span className="sr-only">{t('computers:computer.spec.was', 'Was')} </span><s>{children}</s><span className="sr-only">, </span></>;
}

/** What running the size uses an hour, beside what it uses now where that
 *  differs; roughly what that comes to in a month; and the provider's own prices.
 *  Where it goes by use, the hour is a range, from idle to fully used. */
export function CreditsPerHour({ cost, kind, spec, now }: { cost: ComputerRunningCost | null | undefined; kind: string | null; spec: ComputerSize; now?: ComputerSize | null }) {
  const { t } = useTranslation();
  const locale = useLocale();
  const rate = kind ? cost?.rates[kind] : null;
  if (!cost || !rate) return null;
  const whole = (s: ComputerSize) => integer(creditsPerHour(rate, s) ?? 0, locale);
  const idle = rate.idle_per_hour ?? null;
  const was = now && idle === null ? whole(now) : null;
  const most = creditsPerHour(rate, spec) ?? 0;
  const month = monthLine(t, locale, cost, idle === null ? most : Math.min(most, Math.max(idle, rate.usual_per_hour ?? 0)), idle !== null && rate.usual_per_hour == null);
  return (
    <span className="spec-credits" data-testid="credits-per-hour">
      {was !== null && was !== whole(spec) && <Was>{was}</Was>}
      <b>
        {idle === null ? whole(spec) : t('computers:computer.spec.creditsRange', '{{from}} to {{to}}', { from: integer(idle, locale), to: whole(spec) })}
      </b>{' '}
      {cost.charged || idle !== null ? t('computers:computer.spec.creditsPerHour', 'credits an hour') : t('computers:computer.spec.creditsNotCharged', 'credits an hour, not charged yet')}
      {month && <small>{month}</small>}
      <small>{idle === null ? priceLine(t, locale, rate) : cost.charged ? t('computers:computer.spec.priceByUse', 'By what it uses, from idle to fully busy') : t('computers:computer.spec.priceByUseNotCharged', 'By what it uses, not charged yet')}</small>
    </span>
  );
}

/** Roughly what a month comes to, said with the hours it assumes: a month
 *  rarely repeats the last within half or double, so two digits are plenty.
 *  With `atLeast`, `perHour` is the least an hour uses, and a plus says so. */
function monthLine(t: Translate, locale: string, cost: ComputerRunningCost, perHour: number, atLeast: boolean): string | null {
  if (!cost.monthly_hours || !cost.hours_basis || perHour === 0) return null;
  const hours = Math.max(1, Math.round(cost.monthly_hours));
  const parts = { credits: twoDigits(hours * perHour, locale) + (atLeast ? '+' : ''), hours: integer(hours, locale) };
  return cost.hours_basis === 'own'
    ? t('computers:computer.spec.monthOwn', 'About {{credits}} a month at your usual {{hours}} h', parts)
    : t('computers:computer.spec.monthOthers', 'About {{credits}} a month at a typical {{hours}} h', parts);
}

/** What the provider charges by, in one line. */
function priceLine(t: Translate, locale: string, rate: ComputerCreditRate): string {
  const n = (credits: number) => threeDigits(credits, locale);
  const parts = { cpu: n(rate.per_vcpu), memory: n(rate.per_memory_gib), disk: n(rate.per_disk_gib), free: n(rate.free_disk_gib) };
  if (rate.per_disk_gib === 0) return t('computers:computer.spec.priceDiskFree', '{{cpu}}/vCPU, {{memory}}/GB memory, disk free', parts);
  if (rate.free_disk_gib === 0) return t('computers:computer.spec.priceDisk', '{{cpu}}/vCPU, {{memory}}/GB memory, {{disk}}/GB disk', parts);
  return t('computers:computer.spec.priceDiskOver', '{{cpu}}/vCPU, {{memory}}/GB memory, {{disk}}/GB disk over {{free}} GB', parts);
}

/** The size a plan gives a computer left to it: the largest on offer the plan holds. */
export function planTier(offer: TierOffer, quota: WorkspaceQuota | null | undefined): ResourceTier {
  const given = quota?.allowance?.automatic_tier;
  return offer.tiers
    .filter((id) => (given ? TIER_ORDER.indexOf(id) <= TIER_ORDER.indexOf(given) : !isTierBlocked(tierCapacity(quota, id))))
    .at(-1) ?? 'standard';
}

interface SpecPickerProps {
  offer: TierOffer;
  sizes: ComputerSizeRange;
  value: ComputerSize;
  onChange: (spec: ComputerSize) => void;
  /** The size it is now, marked on each dial. */
  current?: ComputerSize | null;
  /** Disk in use, which the disk dial cannot go below. */
  usedGib?: number | null;
  /** What says so, where it is not what is in use now. */
  usedNote?: string;
  quota?: WorkspaceQuota | null;
  /** The size it is now, by name, whose larger slot is already its own. */
  currentTier?: ComputerSizeId | null;
  /**
   * A choice ahead of the named sizes for leaving the size to the plan.
   * `checked` while it is the selection, `value` then being the plan's size;
   * moving a dial takes the size back from the plan.
   */
  automatic?: { checked: boolean; onSelect: () => void };
  /** The part whose dial the pointer or the keyboard is on, for the drawing to pick out. */
  onPart: Dispatch<SetStateAction<MachinePart | null>>;
}

export function SpecPicker({ offer, sizes, value, onChange, current = null, usedGib = null, usedNote, quota, currentTier = null, automatic, onPart }: SpecPickerProps) {
  const { t } = useTranslation();
  const locale = useLocale();
  const presetId = useId();
  const offPlan = !automatic?.checked && !(current && sameSpec(current, value))
    && sizeBlockReason(offer, quota, value) === 'not_on_plan';
  const fits = (gib: number) => usedGib === null || gib >= usedGib;
  const gb = (n: number) => t('workspace.tierFact.gb', '{{count}} GB', { count: n });
  const dial = (part: MachinePart, onPartChange: (n: number) => void) => ({
    onChange: onPartChange,
    // A dial let go clears only itself: the next one takes over before it blurs.
    onActive: (on: boolean) => onPart((now) => (on ? part : now === part ? null : now)),
  });
  return (
    <div className="spec-picker">
      <div className="spec-presets">
        <div className="spec-dial-head">
          <span id={presetId} className="spec-label">{t('computers:computer.spec.startFrom', 'Start from')}</span>
          {automatic?.checked ? (
            <span className="spec-dial-note">{t('computers:computer.spec.automaticNote', 'Sized by your plan')}</span>
          ) : offPlan ? (
            <span className="spec-dial-note" data-off-plan role="status">{t('computers:computer.spec.offPlan', 'Larger than your plan includes')}</span>
          ) : (
            <SlotNote quota={quota} currentTier={currentTier && countedTier(offer, currentTier)} />
          )}
        </div>
        <SegmentedControl
          labelledBy={presetId}
          value={automatic?.checked ? AUTOMATIC : tierOfSpec(offer, value)}
          onChange={(id) => {
            if (id === AUTOMATIC) {
              automatic?.onSelect();
              return;
            }
            const spec = sizeOf(offer.specs, id);
            if (spec) onChange(spec);
          }}
          options={[
            ...(automatic ? [{ value: AUTOMATIC, label: t('computers:computer.spec.automatic', 'Automatic') } as const] : []),
            ...offer.tiers.map((id) => ({
              value: id,
              label: tierLabel(t, id),
              disabled: isTierBlocked(tierCapacity(quota, id)) || !fits(sizeOf(offer.specs, id)?.disk_gib ?? 0),
            })),
          ]}
        />
      </div>
      <div className="spec-dials">
      <Dial
        label={t('computers:computer.spec.cpu', 'CPU')}
        values={sizes.cpu}
        value={value.cpu}
        current={current?.cpu}
        format={(n) => t('workspace.tierFact.cpu', '{{count}} vCPU', { count: n })}
        {...dial('cpu', (cpu) => onChange({ ...value, cpu }))}
      />
      <Dial
        label={t('computers:computer.spec.memory', 'Memory')}
        values={sizes.memory_gib}
        value={value.memory_gib}
        current={current?.memory_gib}
        format={gb}
        {...dial('memory', (memory_gib) => onChange({ ...value, memory_gib }))}
      />
      <Dial
        label={t('computers:computer.spec.disk', 'Disk')}
        values={sizes.disk_gib}
        value={value.disk_gib}
        current={current?.disk_gib}
        format={gb}
        held={usedGib}
        heldNote={usedGib === null ? null : usedNote ?? t('computers:computer.spec.inUse', '{{n}} GB in use', { n: oneDecimal(usedGib, locale) })}
        {...dial('disk', (disk_gib) => onChange({ ...value, disk_gib }))}
      />
      </div>
    </div>
  );
}

interface DialProps {
  label: string;
  values: readonly number[];
  value: number;
  current?: number;
  format: (n: number) => string;
  onChange: (n: number) => void;
  onActive: (on: boolean) => void;
  /** Values under this are taken and cannot be picked. */
  held?: number | null;
  heldNote?: string | null;
}

/** Where `n` falls along the notches, 0 to 1, between two where it is between their values. */
function placeOf(values: readonly number[], n: number): number {
  const last = values.length - 1;
  if (last < 1 || n <= values[0]) return 0;
  const up = values.findIndex((v) => v >= n);
  if (up < 0) return 1;
  return (up - 1 + (n - values[up - 1]) / (values[up] - values[up - 1])) / last;
}

/** A slider that stops at the values on offer, each notch named and clickable. */
function Dial({ label, values, value, current, format, onChange, onActive, held = null, heldNote = null }: DialProps) {
  const id = useId();
  const noteId = useId();
  const last = values.length - 1;
  // A value no longer on offer stands on the notch under it, so up is still up.
  const index = Math.max(0, values.findLastIndex((v) => v <= value));
  const fits = held === null ? 0 : values.findIndex((v) => v >= held);
  // More in use than any value on offer: the largest is the nearest to it.
  const min = fits < 0 ? last : fits;
  const changed = current !== undefined && current !== value;
  const at = (n: number) => ({ '--at': placeOf(values, n) }) as CSSProperties;
  return (
    <div className="spec-dial" onPointerEnter={() => onActive(true)} onPointerLeave={() => onActive(false)}>
      <div className="spec-dial-head">
        <label htmlFor={id} className="spec-label">{label}</label>
        {heldNote && <span id={noteId} className="spec-dial-note">{heldNote}</span>}
        {/* Quiet: the slider itself says each value it stops at. */}
        <output htmlFor={id} className="spec-dial-value" aria-live="off">
          {changed && <span className="spec-dial-was"><Was>{format(current)}</Was></span>}
          {format(value)}
        </output>
      </div>
      <div className="spec-dial-track">
        <span className="spec-dial-rail" aria-hidden="true" />
        <span className="spec-dial-fill" style={at(value)} aria-hidden="true" />
        {held !== null && <span className="spec-dial-held" style={at(held)} aria-hidden="true" />}
        {values.map((v, i) => (
          <span key={v} className="spec-dial-notch" data-on={i <= index || undefined} data-now={v === current || undefined} style={at(v)} aria-hidden="true">
            <span data-picked={v === value || undefined} data-held={i < min || undefined}>{v}</span>
          </span>
        ))}
        <span className="spec-dial-knob" style={at(value)} aria-hidden="true" />
        <input
          id={id}
          type="range"
          min={0}
          max={last}
          step={1}
          value={index}
          aria-valuetext={format(value)}
          aria-describedby={heldNote ? noteId : undefined}
          onChange={(e) => onChange(values[Math.max(min, Number(e.target.value))])}
          onFocus={(e) => { if (e.currentTarget.matches(':focus-visible')) onActive(true); }}
          onBlur={() => onActive(false)}
        />
      </div>
    </div>
  );
}
