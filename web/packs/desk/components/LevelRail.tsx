import { useTranslation } from 'react-i18next';
import type { DeskSetup } from '../api';
import { entryBounds, railAt, railSpan } from '../levels';

/**
 * One setup's levels on a line: the stop, the entry zone, the targets and the
 * live price. Loss and profit carry their semantic colours; the price is the
 * primary text, so nothing here borrows the accent (DESIGN.md).
 */
export function LevelRail({ setup, price }: { setup: DeskSetup; price: number | null }) {
  const { t } = useTranslation();
  const span = railSpan(setup, price);
  const [low, high] = entryBounds(setup);
  const zoneLeft = railAt(low, span) * 100;
  const zoneWidth = Math.max(railAt(high, span) * 100 - zoneLeft, 1.2);
  const tick = (left: number, color: string, key: string, label: string) => (
    <span
      key={key}
      aria-hidden="true"
      title={label}
      className="absolute top-1/2 h-3 w-0.5 -translate-x-1/2 -translate-y-1/2 rounded-full"
      style={{ left: `${left}%`, background: color }}
    />
  );
  return (
    <div
      role="img"
      aria-label={t('desk:rail.label')}
      className="relative h-4 w-full"
    >
      <span
        aria-hidden="true"
        className="absolute inset-x-0 top-1/2 h-px -translate-y-1/2"
        style={{ background: 'var(--color-border-muted)' }}
      />
      <span
        aria-hidden="true"
        className="absolute top-1/2 h-2 -translate-y-1/2 rounded-sm"
        style={{
          left: `${zoneLeft}%`,
          width: `${zoneWidth}%`,
          background: 'color-mix(in srgb, var(--color-text-primary) 22%, transparent)',
        }}
      />
      {tick(railAt(setup.stop, span) * 100, 'var(--color-loss)', 'stop', t('desk:levels.stop'))}
      {setup.targets.map((target, i) =>
        tick(railAt(target, span) * 100, 'var(--color-profit)', `tp${i}`, t('desk:levels.target', { n: i + 1 })),
      )}
      {price != null ? (
        <span
          aria-hidden="true"
          className="absolute top-1/2 h-2.5 w-2.5 -translate-x-1/2 -translate-y-1/2 rounded-full border-2"
          style={{
            left: `${railAt(price, span) * 100}%`,
            background: 'var(--color-text-primary)',
            borderColor: 'var(--color-bg-card)',
          }}
        />
      ) : null}
    </div>
  );
}
