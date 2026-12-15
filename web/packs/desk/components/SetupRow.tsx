import { useTranslation } from 'react-i18next';
import { ArrowDownRight, ArrowUpRight } from 'lucide-react';
import { useLocale } from '@/hooks/useLocale';
import type { DeskSetup } from '../api';
import { levelState, rMultiples, type LevelState } from '../levels';
import { LevelRail } from './LevelRail';
import { formatAway, formatLevel, formatR } from './numbers';

const MONO = { fontFamily: "'JetBrains Mono', 'Menlo', monospace", fontVariantNumeric: 'tabular-nums' } as const;

function StateChip({ state, expired }: { state: LevelState; expired: boolean }) {
  const { t } = useTranslation();
  const locale = useLocale();
  if (expired) return <Chip color="var(--color-text-tertiary)">{t('desk:state.expired')}</Chip>;
  switch (state.kind) {
    case 'no_price':
      return <Chip color="var(--color-text-tertiary)">{t('desk:state.noPrice')}</Chip>;
    case 'waiting':
      return (
        <Chip color="var(--color-text-secondary)">
          {t(state.price === 'above' ? 'desk:state.aboveEntry' : 'desk:state.belowEntry', {
            away: formatAway(state.away, locale).replace(/^[+-]/, ''),
          })}
        </Chip>
      );
    case 'in_zone':
      return (
        <Chip color="var(--color-text-primary)" dot="var(--color-accent-primary)">
          {t('desk:state.inZone')}
        </Chip>
      );
    case 'trigger':
      return (
        <Chip color="var(--color-text-primary)" dot="var(--color-accent-primary)">
          {t('desk:state.trigger')}
        </Chip>
      );
    case 'running':
      return <Chip color="var(--color-profit)">{t('desk:state.running', { n: state.toward })}</Chip>;
    case 'past_stop':
      return <Chip color="var(--color-loss)">{t('desk:state.pastStop')}</Chip>;
    case 'target':
      return <Chip color="var(--color-profit)">{t('desk:state.target', { n: state.index })}</Chip>;
  }
}

function Chip({ children, color, dot }: { children: React.ReactNode; color: string; dot?: string }) {
  return (
    <span
      className="inline-flex items-center gap-1.5 whitespace-nowrap rounded-full border px-2.5 py-0.5 text-xs"
      style={{ color, borderColor: 'var(--color-border-muted)' }}
    >
      {dot ? <span aria-hidden="true" className="h-1.5 w-1.5 rounded-full" style={{ background: dot }} /> : null}
      {children}
    </span>
  );
}

/** One setup: its side and name, its levels on a rail, the figures, and where the price sits. */
export function SetupRow({
  setup,
  index,
  price,
  reference,
  decimals,
  expired,
}: {
  setup: DeskSetup;
  index: number;
  price: number | null;
  /** The price the plan was written at, null for plans recorded before it was kept. */
  reference: number | null;
  decimals: number;
  expired: boolean;
}) {
  const { t } = useTranslation();
  const locale = useLocale();
  const level = (v: number) => formatLevel(v, decimals, locale);
  const long = setup.side === 'long';
  const Arrow = long ? ArrowUpRight : ArrowDownRight;
  const entry =
    setup.entry_high != null && setup.entry_high !== setup.entry_low
      ? `${level(setup.entry_low)}–${level(setup.entry_high)}`
      : level(setup.entry_low);
  return (
    <li className="@container py-4">
      {/* Two columns where the row has the room (the Desk), stacked where it
          has not (the chat column, a phone). */}
      <div className="grid gap-3 @3xl:grid-cols-[minmax(0,1.15fr)_minmax(0,1fr)] @3xl:items-center @3xl:gap-8">
      <div className="min-w-0">
        <div className="flex items-start gap-2">
          <span className="pt-0.5 text-xs" style={{ ...MONO, color: 'var(--color-text-quaternary)' }}>
            {index + 1}
          </span>
          <Arrow
            aria-label={t(long ? 'desk:side.long' : 'desk:side.short')}
            className="mt-0.5 h-4 w-4 shrink-0"
            style={{ color: long ? 'var(--color-profit)' : 'var(--color-loss)' }}
          />
          <span className="line-clamp-2 min-w-0 flex-1 text-sm font-medium" style={{ color: 'var(--color-text-primary)' }}>
            {setup.label}
          </span>
          <span className="shrink-0">
            <StateChip state={levelState(setup, price, reference)} expired={expired} />
          </span>
        </div>
        <p className="mt-1 pl-[26px] text-xs leading-5" style={{ color: 'var(--color-text-tertiary)' }}>
          {setup.counter_trend ? `${t('desk:setup.counterTrend')} · ` : ''}
          {[setup.trigger, setup.window].filter(Boolean).join(' · ')}
          {setup.kill_if ? (
            <>
              {setup.trigger || setup.window ? ' · ' : ''}
              {t('desk:setup.killIf', { what: setup.kill_if })}
            </>
          ) : null}
        </p>
      </div>
      <div className="flex min-w-0 flex-col gap-1.5">
        <LevelRail setup={setup} price={expired ? null : price} />
        <dl className="flex flex-wrap gap-x-6 gap-y-2 text-xs" style={MONO}>
          <Figure label={t('desk:levels.entry')} value={entry} />
          <Figure label={t('desk:levels.stop')} value={level(setup.stop)} color="var(--color-loss)" />
          <Figure label={t('desk:levels.targets')} value={setup.targets.map(level).join(' / ')} color="var(--color-profit)" />
          <Figure
            label={t('desk:levels.reward')}
            value={rMultiples(setup).map((r) => formatR(r, locale)).join(' / ') || '—'}
          />
        </dl>
      </div>
      </div>
    </li>
  );
}

function Figure({ label, value, color }: { label: string; value: string; color?: string }) {
  return (
    <div className="min-w-0">
      <dt className="text-[11px]" style={{ color: 'var(--color-text-quaternary)' }}>
        {label}
      </dt>
      <dd className="whitespace-nowrap" style={{ color: color ?? 'var(--color-text-primary)' }}>
        {value}
      </dd>
    </div>
  );
}
