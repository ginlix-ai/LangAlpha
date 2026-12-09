import { useState } from 'react';
import { useTranslation } from 'react-i18next';
import { Ruler, SquareDashedMousePointer } from 'lucide-react';
import type { SelectionPreviewShape, UserMessage } from '@/types/chat';
import { SelectionContextPreview } from './SelectionContextPreview';
import { selectionPriceBounds } from './selectionBounds';

/**
 * Read-only cards below the user bubble summarizing the chart selections
 * (region / price level + note) attached to this send. Styled like the
 * widget-context cards: an icon thumb plus a title and a note/bounds snippet.
 * Clicking a card opens a "how the agent sees it" preview of its context.
 */
export function InlineSelectionCards({ selections }: { selections: SelectionPreviewShape[] }) {
  const { t } = useTranslation();
  const [previewed, setPreviewed] = useState<SelectionPreviewShape | null>(null);
  return (
    <div className="flex flex-col items-end gap-1.5">
      {selections.map((s) => {
        const Icon = s.selectionType === 'region' ? SquareDashedMousePointer : Ruler;
        const title = s.selectionType === 'region'
          ? t('marketView:selection.cardRegionTitle')
          : t('marketView:selection.cardPriceTitle');
        // en-US on purpose: the bounds mirror the context text the agent receives.
        const bounds = selectionPriceBounds(s, 'en-US');
        // Prefer the user's note as the snippet; fall back to the bounds.
        const snippet = s.comment ? `“${s.comment}”` : bounds;
        return (
          <button
            key={`${s.selectionType}-${s.symbol}-${s.timeframe}-${s.priceLow}-${s.priceHigh}-${s.timeStart ?? ''}`}
            type="button"
            onClick={() => setPreviewed(s)}
            title={t('marketView:selection.cardOpenPreview')}
            className="flex items-center gap-2.5 text-left transition-colors hover:brightness-105"
            style={{
              width: 280,
              maxWidth: '100%',
              padding: '8px 12px',
              borderRadius: 10,
              background: 'var(--color-bg-elevated)',
              border: '1px solid var(--color-border-muted)',
              boxShadow: 'var(--shadow-card)',
              cursor: 'pointer',
            }}
          >
            <div
              className="flex items-center justify-center shrink-0"
              style={{
                width: 34,
                height: 34,
                borderRadius: 8,
                background: 'var(--color-accent-soft)',
                color: 'var(--color-accent-light)',
              }}
            >
              <Icon className="h-4 w-4" />
            </div>
            <div className="min-w-0 flex flex-col">
              <div
                className="truncate"
                style={{ fontSize: '0.8125rem', fontWeight: 600, color: 'var(--color-text-primary)' }}
              >
                {title}
                <span style={{ fontWeight: 400, color: 'var(--color-text-tertiary)' }}>
                  {' · '}{s.symbol} {s.timeframe}
                </span>
              </div>
              <div
                className="truncate"
                style={{ fontSize: '0.75rem', color: 'var(--color-text-secondary)' }}
              >
                {snippet}
              </div>
            </div>
          </button>
        );
      })}
      <SelectionContextPreview selection={previewed} onClose={() => setPreviewed(null)} />
    </div>
  );
}

/** The chart selections a user's message carried, under its bubble; nothing for a message with none. */
export function ChartSelectionDeck({ message }: { message: UserMessage }) {
  const selections = message.chartSelections;
  return selections && selections.length > 0 ? <InlineSelectionCards selections={selections} /> : null;
}
